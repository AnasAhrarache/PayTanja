"""Job Spark Structured Streaming PayTanja.

Une seule application Spark (un seul driver, économe en RAM) qui lance 3 requêtes
indépendantes, chacune avec son checkpoint :

  1. detection  (trigger 0 s)  : transactions -> règles -> topic `alertes`
       - opérateur à état applyInPandasWithState par carte_id (rafale + voyage impossible),
         en event time avec watermark, mode `update` -> l'alerte part dès la transaction
         fautive, sans attendre la fin d'une fenêtre ;
       - foreachBatch : jointure flux-table statique avec Gold (montant moyen et seuil de
         rafale de chaque carte, relus quand un nouveau snapshot est publié) + liste de surveillance des commerçants.
         À ~25 tx/s un micro-batch fait ~25-50 lignes : on le collecte sur le driver
         (un seul job Spark) et on applique les deux règles sans état en mémoire, puis on
         publie avec un producteur Kafka idempotent. À fort débit, on garderait ces deux
         jointures en DataFrame (broadcast) côté exécuteurs.
  2. bronze     (trigger 15 s) : transactions -> MERGE Iceberg lake.bronze.transactions
                                 + upsert Cassandra (20 dernières transactions par carte)
  3. alertes    (trigger 15 s) : topic `alertes` -> MERGE Iceberg lake.bronze.alertes

Séparer la détection (latence < 5 s) des écritures Iceberg (un commit coûte 1-3 s)
évite que le stockage ralentisse les alertes.
"""
import json
import os
import sys
import time
from datetime import datetime, timezone

import pandas as pd
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming.state import GroupState, GroupStateTimeout
from pyspark.sql.types import (BooleanType, DoubleType, IntegerType, LongType, StringType,
                               StructField, StructType, TimestampType)

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from commun.horloge import HorlogeMonotone  # noqa: E402
from commun.referentiel import FICHIER_SURVEILLANCE  # noqa: E402
from commun.tables import BRONZE_ALERTES, BRONZE_TX, GOLD_MOYENNE, creer_tables  # noqa: E402
from streaming import cassandra_sink  # noqa: E402
from streaming.regles import (FENETRE_VOYAGE_MS, SEUIL_RAFALE, etat_vide, rafale_adaptative,  # noqa: E402
                              rapport_rafale, rapport_voyage, score, traiter_carte)

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka-1:19092,kafka-2:19092,kafka-3:19092")
CHECKPOINTS = os.environ.get("CHECKPOINTS", "/opt/checkpoints")
WATERMARK = os.environ.get("WATERMARK", "1 minute")
# Trigger 0 s (= défaut de Spark) : micro-batchs enchaînés dès que le précédent se termine.
# Plus faible latence, et aucune attente basée sur l'horloge murale (qui saute sur la VM).
TRIGGER_DETECTION = os.environ.get("TRIGGER_DETECTION", "0 seconds")
TRIGGER_STOCKAGE = os.environ.get("TRIGGER_STOCKAGE", "15 seconds")
PERIODE_CONTROLE_GOLD_S = int(os.environ.get("PERIODE_CONTROLE_GOLD_S", 60))
FACTEUR_MONTANT = 10.0     # « montant supérieur à 10 fois la moyenne habituelle de la carte »

SCHEMA_TX = StructType([
    StructField("tx_id", StringType()), StructField("carte_id", StringType()),
    StructField("montant", DoubleType()), StructField("ville", StringType()),
    StructField("lat", DoubleType()), StructField("lon", DoubleType()),
    StructField("commercant_id", StringType()), StructField("ts", StringType()),
    StructField("fraude_injectee", BooleanType()), StructField("type_fraude", StringType()),
    StructField("scenario_id", StringType()),
])

SCHEMA_ALERTE = StructType([
    StructField("tx_id", StringType()), StructField("regle", StringType()),
    StructField("score", DoubleType()), StructField("carte_id", StringType()),
    StructField("ts", StringType()), StructField("ts_alerte", StringType()),
    StructField("montant", DoubleType()), StructField("ville", StringType()),
    StructField("commercant_id", StringType()), StructField("details", StringType()),
])

# Colonnes visibles par les règles : fraude_injectee / type_fraude / scenario_id sont
# volontairement EXCLUES (vérité terrain réservée à l'évaluation).
COLONNES_REGLES = ["tx_id", "carte_id", "montant", "ville", "lat", "lon", "commercant_id", "ts", "kafka_ts"]

SORTIE_ETAT = StructType([
    StructField("tx_id", StringType()), StructField("carte_id", StringType()),
    StructField("montant", DoubleType()), StructField("ville", StringType()),
    StructField("lat", DoubleType()), StructField("lon", DoubleType()),
    StructField("commercant_id", StringType()), StructField("ts", TimestampType()),
    StructField("kafka_ts", TimestampType()),
    StructField("nb_1min", IntegerType()), StructField("nb_1min_prec", IntegerType()),
    StructField("duree_6tx_s", DoubleType()), StructField("rafale", BooleanType()),
    StructField("voyage", BooleanType()), StructField("voyage_ville_precedente", StringType()),
    StructField("voyage_distance_km", DoubleType()), StructField("voyage_ecart_s", DoubleType()),
])
SCHEMA_ETAT = StructType([StructField("json", StringType())])


def log(msg: str) -> None:
    print(f"[{datetime.now(timezone.utc):%H:%M:%S}] {msg}", flush=True)


def lire_kafka(spark: SparkSession, topic: str, max_offsets: int) -> DataFrame:
    # failOnDataLoss : si les offsets du checkpoint n'existent plus dans Kafka (le job est resté
    # arrêté plus longtemps que la rétention de 72 h et Kafka a supprimé les messages non lus),
    # Spark refuse par défaut de continuer et le job s'arrête en boucle.
    # Ces messages sont perdus de toute façon : on continue avec un WARN dans les logs.
    # FAIL_ON_DATA_LOSS=true rétablit l'arrêt (comportement prudent, à préférer en production).
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", BOOTSTRAP)
            .option("subscribe", topic)
            .option("startingOffsets", "earliest")
            .option("maxOffsetsPerTrigger", max_offsets)
            .option("failOnDataLoss", os.environ.get("FAIL_ON_DATA_LOSS", "false"))
            .load())


def transactions(spark: SparkSession, max_offsets: int) -> DataFrame:
    brut = lire_kafka(spark, "transactions", max_offsets)
    return (brut.select(F.from_json(F.col("value").cast("string"), SCHEMA_TX).alias("t"),
                        F.col("partition").alias("kafka_partition"),
                        F.col("offset").alias("kafka_offset"),
                        F.col("timestamp").alias("kafka_ts"))
            .select("t.*", "kafka_partition", "kafka_offset", "kafka_ts")
            .withColumn("ts", F.to_timestamp("ts")))


# ============================================================ 1. DÉTECTION
def etat_par_carte(cle, lots, etat: GroupState):
    """Fonction d'état (une carte) : délègue la logique à streaming.regles.traiter_carte."""
    if etat.hasTimedOut:                   # plus de transaction depuis 30 min d'event time
        etat.remove()
        return
    courant = json.loads(etat.get[0]) if etat.exists else etat_vide()
    pdf = pd.concat(list(lots), ignore_index=True)
    if pdf.empty:
        return
    pdf["ts_ms"] = pdf["ts"].astype("int64") // 1_000_000
    nouvelles = pdf[["ts_ms", "tx_id", "lat", "lon", "ville"]].to_dict("records")
    courant, resultats = traiter_carte(courant, nouvelles)
    etat.update((json.dumps(courant),))
    # Expiration en event time : l'état est supprimé 30 min après la dernière transaction
    t_max = max(e[0] for e in courant["evts"]) if courant["evts"] else int(pdf["ts_ms"].max())
    etat.setTimeoutTimestamp(t_max + FENETRE_VOYAGE_MS)
    if not resultats:
        return
    res = pd.DataFrame(resultats)
    sortie = pdf.drop(columns=["ts_ms"]).merge(res, on="tx_id", how="inner")
    sortie = sortie.drop_duplicates("tx_id")
    yield sortie[[f.name for f in SORTIE_ETAT.fields]]


class ReferenceGold:
    """Jointure flux-table statique avec rafraîchissement.

    Par défaut Spark lit une table statique une seule fois. Ici, dans foreachBatch, on
    vérifie toutes les PERIODE_CONTROLE_GOLD_S secondes l'identifiant du dernier snapshot
    Iceberg de la table Gold ; s'il a changé (batch nocturne publié), on relit la table.
    Coût : une lecture de métadonnées par minute. La table (500 cartes) est gardée en
    mémoire du driver sous forme de dictionnaires : carte_id -> montant moyen, et
    carte_id -> seuil de rafale (règle adaptative).
    """

    def __init__(self, spark: SparkSession):
        self.spark = spark
        self.snapshot = None
        self.moyennes: dict[str, float] | None = None
        self.seuils: dict[str, float] = {}
        self.dernier_controle = 0.0

    def _snapshot_courant(self):
        try:
            lignes = self.spark.sql(f"SELECT snapshot_id FROM {GOLD_MOYENNE}.snapshots "
                                    "ORDER BY committed_at DESC LIMIT 1").collect()
            return lignes[0][0] if lignes else None
        except Exception as e:  # table absente (démarrage à froid)
            log(f"Gold indisponible ({type(e).__name__}) : règle montant inactive")
            return None

    def obtenir(self) -> dict[str, float] | None:
        if time.monotonic() - self.dernier_controle >= PERIODE_CONTROLE_GOLD_S:
            self.dernier_controle = time.monotonic()
            snap = self._snapshot_courant()
            if snap is not None and snap != self.snapshot:
                lignes = [r.asDict() for r in self.spark.table(GOLD_MOYENNE).collect()]
                self.moyennes = {r["carte_id"]: r["montant_moyen"] for r in lignes if r["montant_moyen"]}
                # Absent d'une table écrite par une version antérieure du batch : variante inactive
                self.seuils = {r["carte_id"]: r["seuil_rafale"] for r in lignes if r.get("seuil_rafale")}
                self.snapshot = snap
                log(f"Gold (moyenne par carte) rechargé : snapshot {snap}, {len(self.moyennes)} cartes, "
                    f"{sum(s > SEUIL_RAFALE for s in self.seuils.values())} seuils de rafale au-dessus de {SEUIL_RAFALE}")
        return self.moyennes


def alerte_rafale(base: dict, r, regle: str, seuil: float) -> dict:
    return {**base, "regle": regle, "score": score(rapport_rafale(r.duree_6tx_s, seuil)),
            "details": json.dumps({"nb_transactions_1min": int(r.nb_1min), "seuil": seuil,
                                   "duree_6tx_s": round(r.duree_6tx_s, 1)})}


def construire_alertes(lot: pd.DataFrame, moyennes: dict[str, float] | None,
                       surveilles: dict[str, str], seuils: dict[str, float] | None = None) -> list[dict]:
    """Alertes d'un micro-batch : une alerte par transaction et par règle déclenchée.

    `lot` = sortie de l'opérateur à état (une ligne par transaction, avec les indicateurs
    rafale/voyage déjà calculés en event time). Les deux règles sans état (montant,
    commerçant) sont des recherches dans des tables de référence en mémoire.
    Score gradué dans [0,5 ; 1[ (streaming.regles.score) selon le dépassement du seuil :
    ratio montant/moyenne, cadence de la rafale, vitesse du voyage. L'appartenance à la liste de
    surveillance est binaire : score 1.
    """
    alertes = []
    for r in lot.itertuples(index=False):
        base = {"tx_id": r.tx_id, "score": 1.0, "carte_id": r.carte_id, "ts": r.ts,
                "montant": float(r.montant), "ville": r.ville, "commercant_id": r.commercant_id}
        moy = moyennes.get(r.carte_id) if moyennes else None
        if moy and r.montant > FACTEUR_MONTANT * moy:
            alertes.append({**base, "regle": "montant_anormal", "score": score(r.montant / moy / FACTEUR_MONTANT),
                            "details": json.dumps(
                {"moyenne_carte": round(moy, 2), "ratio": round(r.montant / moy, 1)})})
        if r.rafale:
            alertes.append(alerte_rafale(base, r, "rafale", SEUIL_RAFALE))
        seuil = (seuils or {}).get(r.carte_id)
        if seuil and rafale_adaptative(r.nb_1min, r.nb_1min_prec, seuil):
            alertes.append(alerte_rafale(base, r, "rafale_adaptative", seuil))
        if r.voyage:
            alertes.append({**base, "regle": "voyage_impossible",
                            "score": score(rapport_voyage(r.voyage_distance_km, r.voyage_ecart_s)),
                            "details": json.dumps(
                {"ville_precedente": r.voyage_ville_precedente, "distance_km": r.voyage_distance_km,
                 "ecart_s": r.voyage_ecart_s}, ensure_ascii=False)})
        if r.commercant_id in surveilles:
            alertes.append({**base, "regle": "commercant_risque",
                            "details": json.dumps({"motif": surveilles[r.commercant_id]}, ensure_ascii=False)})
    return alertes


def iso_ms(t) -> str:
    return pd.Timestamp(t).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def demarrer_detection(spark: SparkSession):
    from confluent_kafka import Producer

    gold = ReferenceGold(spark)
    surveilles = pd.read_csv(FICHIER_SURVEILLANCE).set_index("commercant_id")["motif"].to_dict()
    # Producteur Kafka fiable côté driver (acks=all + idempotence), comme le générateur
    producteur = Producer({"bootstrap.servers": BOOTSTRAP, "acks": "all",
                           "enable.idempotence": True, "linger.ms": 5})
    horloge = HorlogeMonotone()      # horodatage des alertes insensible aux sauts d'horloge de la VM

    flux = (transactions(spark, max_offsets=5000)
            .select(*COLONNES_REGLES)
            .withWatermark("ts", WATERMARK)                 # event time + watermark
            .groupBy("carte_id")
            .applyInPandasWithState(etat_par_carte, SORTIE_ETAT, SCHEMA_ETAT, "update",
                                    GroupStateTimeout.EventTimeTimeout))

    def traiter_lot(lot: DataFrame, batch_id: int):
        # UN SEUL job Spark par micro-batch : l'opérateur à état + collecte (~25-50 lignes).
        pdf = lot.toPandas()
        if pdf.empty:
            return
        alertes = construire_alertes(pdf, gold.obtenir(), surveilles, gold.seuils)
        instant = horloge.maintenant()
        ts_alerte, ts_alerte_ms = iso_ms(instant.replace(tzinfo=None)), int(instant.timestamp() * 1000)
        for a in alertes:
            a["ts"], a["ts_alerte"] = iso_ms(a["ts"]), ts_alerte
            producteur.produce("alertes", key=a["carte_id"], value=json.dumps(a, ensure_ascii=False),
                               timestamp=ts_alerte_ms)
        # flush avant la fin du foreachBatch : le micro-batch n'est validé (checkpoint) que
        # si les alertes sont acquittées par Kafka -> au moins une fois, jamais de perte.
        restant = producteur.flush(30)
        if restant:
            raise RuntimeError(f"{restant} alertes non acquittées par Kafka")

    return (flux.writeStream.queryName("detection").outputMode("update")
            .foreachBatch(traiter_lot)
            .option("checkpointLocation", f"{CHECKPOINTS}/detection")
            .trigger(processingTime=TRIGGER_DETECTION).start())


# ============================================================ 2. BRONZE + CASSANDRA
def demarrer_bronze(spark: SparkSession):
    def traiter_lot(lot: DataFrame, batch_id: int):
        src = (lot.dropDuplicates(["tx_id"])
               .withColumn("ingestion_ts", F.current_timestamp()).persist())
        try:
            bornes = src.agg(F.min("ts"), F.max("ts"), F.count("*")).collect()[0]
            if bornes[2] == 0:
                return
            src.createOrReplaceTempView("lot_bronze")
            # MERGE idempotent : une transaction déjà présente (rejeu après redémarrage)
            # n'est pas réinsérée. Le filtre sur ts (même ts pour un même tx_id) permet à
            # Iceberg d'élaguer les fichiers des autres jours (partitionnement caché).
            lot.sparkSession.sql(f"""
                MERGE INTO {BRONZE_TX} t
                USING lot_bronze s
                ON t.tx_id = s.tx_id AND t.ts = s.ts
                   AND t.ts BETWEEN TIMESTAMP '{bornes[0]}' AND TIMESTAMP '{bornes[1]}'
                WHEN NOT MATCHED THEN INSERT *""")
            lignes = [(r.carte_id, r.ts, r.tx_id, r.montant, r.ville, r.commercant_id)
                      for r in src.select("carte_id", "ts", "tx_id", "montant", "ville",
                                          "commercant_id").collect()]
            n = cassandra_sink.ecrire(lignes)
            log(f"bronze lot {batch_id} : {bornes[2]} tx (MERGE Iceberg), {n} upserts Cassandra")
        finally:
            src.unpersist()

    return (transactions(spark, max_offsets=50000)
            .writeStream.queryName("bronze").foreachBatch(traiter_lot)
            .option("checkpointLocation", f"{CHECKPOINTS}/bronze")
            .trigger(processingTime=TRIGGER_STOCKAGE).start())


# ============================================================ 3. ALERTES -> ICEBERG
def demarrer_alertes_iceberg(spark: SparkSession):
    def traiter_lot(lot: DataFrame, batch_id: int):
        src = (lot.dropDuplicates(["tx_id", "regle"])
               .withColumn("ingestion_ts", F.current_timestamp()).persist())
        try:
            n = src.count()
            if n == 0:
                return
            src.createOrReplaceTempView("lot_alertes")
            lot.sparkSession.sql(f"""
                MERGE INTO {BRONZE_ALERTES} t
                USING lot_alertes s
                ON t.tx_id = s.tx_id AND t.regle = s.regle AND t.ts = s.ts
                WHEN NOT MATCHED THEN INSERT *""")
            log(f"alertes lot {batch_id} : {n} alertes (MERGE Iceberg)")
        finally:
            src.unpersist()

    flux = (lire_kafka(spark, "alertes", 50000)
            .select(F.from_json(F.col("value").cast("string"), SCHEMA_ALERTE).alias("a"),
                    F.col("timestamp").alias("kafka_ts"))
            .select("a.*", "kafka_ts")
            .withColumn("ts", F.to_timestamp("ts"))
            .withColumn("ts_alerte", F.to_timestamp("ts_alerte"))
            .select("tx_id", "regle", "score", "carte_id", "ts", "ts_alerte", "kafka_ts",
                    "montant", "ville", "commercant_id", "details"))
    return (flux.writeStream.queryName("alertes_iceberg").foreachBatch(traiter_lot)
            .option("checkpointLocation", f"{CHECKPOINTS}/alertes_iceberg")
            .trigger(processingTime=TRIGGER_STOCKAGE).start())


def main():
    spark = (SparkSession.builder.appName("paytanja-streaming")
             # FAIR : les petits jobs de détection ne font pas la queue derrière un MERGE
             .config("spark.scheduler.mode", "FAIR")
             # État petit (500 cartes x 30 min) : state store par défaut (mémoire + fichiers
             # delta dans le checkpoint), plus rapide ici que RocksDB. 4 partitions d'état =
             # 4 cœurs ; ce nombre est figé dans le checkpoint au premier démarrage.
             .config("spark.sql.shuffle.partitions", "4")
             .getOrCreate())
    creer_tables(spark)
    actives = os.environ.get("REQUETES", "detection,bronze,alertes").split(",")
    if "detection" in actives:
        demarrer_detection(spark)
    if "bronze" in actives:
        demarrer_bronze(spark)
    if "alertes" in actives:
        demarrer_alertes_iceberg(spark)
    log(f"Requêtes démarrées : {actives}")
    # Suivi : durée des micro-batchs de détection (pour expliquer la latence mesurée)
    while not spark.streams.awaitAnyTermination(timeout=30):
        for q in spark.streams.active:
            p = q.lastProgress
            if p and q.name == "detection":
                d = p.get("durationMs", {})
                log(f"detection batch {p['batchId']} : {p['numInputRows']} lignes, "
                    f"{p.get('processedRowsPerSecond', 0):.0f} lignes/s, durées(ms)={d}, "
                    f"watermark={p.get('eventTime', {}).get('watermark')}")


if __name__ == "__main__":
    main()
