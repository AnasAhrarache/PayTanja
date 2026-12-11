"""Démarrage à froid : génère un historique puis exécute le batch une fois.

Problème : avant le premier batch nocturne, Gold (moyenne par carte) est vide, donc la
règle « montant anormal » ne peut rien détecter. Solution :
  1. générer N jours d'historique avec le MÊME simulateur que le producteur (mêmes profils
     de cartes, même pseudonymisation), sans fraude injectée (historique supposé sain) ;
  2. l'écrire dans Bronze par MERGE (tx_id déterministes -> relançable sans doublon) ;
  3. exécuter Silver -> contrôle qualité -> Gold pour chaque jour (mêmes jobs que le DAG).

  spark-submit batch/bootstrap_historique.py --jours 3 --tx-par-seconde 0.5
"""
import argparse
import os
import sys
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from batch import controle_qualite, gold_kpi, silver_transactions  # noqa: E402
from commun.pseudo import cle_depuis_env  # noqa: E402
from commun.tables import BRONZE_TX, creer_tables  # noqa: E402
from generateur.simulation import generer_historique  # noqa: E402

SCHEMA = ("tx_id string, carte_id string, montant double, ville string, lat double, lon double, "
          "commercant_id string, ts string, fraude_injectee boolean, type_fraude string, scenario_id string")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--jours", type=int, default=3)
    ap.add_argument("--tx-par-seconde", type=float, default=0.5)
    ap.add_argument("--fin", default=None, help="jour exclu (défaut : aujourd'hui UTC)")
    args = ap.parse_args()

    fin = (datetime.fromisoformat(args.fin).replace(tzinfo=timezone.utc) if args.fin
           else datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0))
    debut = fin - timedelta(days=args.jours)
    spark = SparkSession.builder.appName("bootstrap-historique").getOrCreate()
    creer_tables(spark)

    sans_fraude = {"montant_anormal": 0, "rafale": 0, "voyage_impossible": 0, "commercant_risque": 0}
    txs = generer_historique(debut, fin, args.tx_par_seconde, graine=2026, cle=cle_depuis_env(),
                             taux=sans_fraude)
    txs = [t for t in txs if t["ts"] < fin.isoformat().replace("+00:00", "Z")]
    print(f"Historique généré : {len(txs)} transactions du {debut:%Y-%m-%d} au {fin - timedelta(days=1):%Y-%m-%d}")

    df = (spark.createDataFrame(txs, SCHEMA)
          .withColumn("ts", F.to_timestamp("ts"))
          .withColumn("kafka_partition", F.lit(None).cast("int"))
          .withColumn("kafka_offset", F.lit(None).cast("long"))
          .withColumn("kafka_ts", F.lit(None).cast("timestamp"))
          .withColumn("ingestion_ts", F.current_timestamp()))
    df.createOrReplaceTempView("historique")
    spark.sql(f"""MERGE INTO {BRONZE_TX} t USING historique s
                  ON t.tx_id = s.tx_id AND t.ts = s.ts
                  WHEN NOT MATCHED THEN INSERT *""")
    print(f"Bronze : {spark.table(BRONZE_TX).count()} lignes après MERGE")

    for i in range(args.jours):
        jour = (debut + timedelta(days=i)).strftime("%Y-%m-%d")
        silver_transactions.executer(spark, jour)
        erreurs = controle_qualite.controler(spark, jour)
        if erreurs:
            print("CONTRÔLE QUALITÉ ÉCHOUÉ :", erreurs, file=sys.stderr)
            sys.exit(1)
        gold_kpi.executer(spark, jour)
    spark.table("lake.gold.moyenne_carte").orderBy("carte_id").show(5)
    spark.stop()


if __name__ == "__main__":
    main()
