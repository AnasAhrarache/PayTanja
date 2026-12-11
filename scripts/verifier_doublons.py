"""Vérifie l'absence de doublon et de perte dans Iceberg (test d'arrêt/redémarrage).

Compare :
  * Kafka `transactions` (lecture batch de tout le topic) : nombre de messages et de tx_id distincts ;
  * lake.bronze.transactions : lignes, tx_id distincts, doublons, tx_id Kafka absents de Bronze ;
  * lake.bronze.alertes : lignes, (tx_id, regle) distincts, doublons ;
  * topic `alertes` : alertes publiées (au moins une fois) vs alertes dédoublonnées dans Iceberg.

Usage : docker compose run --rm outils python scripts/verifier_doublons.py [--json sortie.json]
"""
import argparse
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from commun.tables import BRONZE_ALERTES, BRONZE_TX  # noqa: E402

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka-1:19092,kafka-2:19092,kafka-3:19092")


def lire_topic(spark, topic):
    return (spark.read.format("kafka").option("kafka.bootstrap.servers", BOOTSTRAP)
            .option("subscribe", topic).option("startingOffsets", "earliest")
            .option("endingOffsets", "latest").load())


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--json")
    args = ap.parse_args()
    spark = SparkSession.builder.appName("verifier-doublons").config("spark.master", "local[2]").getOrCreate()

    k = lire_topic(spark, "transactions").select(
        F.get_json_object(F.col("value").cast("string"), "$.tx_id").alias("tx_id"))
    kafka_msgs, kafka_distincts = k.count(), k.distinct().count()

    b = spark.table(BRONZE_TX)
    b_lignes, b_distincts = b.count(), b.select("tx_id").distinct().count()
    manquants = k.distinct().join(b.select("tx_id"), "tx_id", "left_anti").count()

    a = spark.table(BRONZE_ALERTES)
    a_lignes, a_distincts = a.count(), a.select("tx_id", "regle").distinct().count()
    ka = lire_topic(spark, "alertes").select(
        F.get_json_object(F.col("value").cast("string"), "$.tx_id").alias("tx_id"),
        F.get_json_object(F.col("value").cast("string"), "$.regle").alias("regle"))
    ka_msgs, ka_distincts = ka.count(), ka.distinct().count()

    res = {
        "kafka_transactions_messages": kafka_msgs,
        "kafka_transactions_tx_distincts": kafka_distincts,
        "bronze_lignes": b_lignes,
        "bronze_tx_distincts": b_distincts,
        "bronze_doublons": b_lignes - b_distincts,
        "tx_kafka_absents_de_bronze": manquants,
        "kafka_alertes_messages": ka_msgs,
        "kafka_alertes_distinctes": ka_distincts,
        "iceberg_alertes_lignes": a_lignes,
        "iceberg_alertes_distinctes": a_distincts,
        "iceberg_alertes_doublons": a_lignes - a_distincts,
    }
    for c, v in res.items():
        print(f"{c:<34} {v}")
    ok = res["bronze_doublons"] == 0 and res["iceberg_alertes_doublons"] == 0
    print("RÉSULTAT :", "OK (aucun doublon)" if ok else "ÉCHEC (doublons)",
          "| perte :", "aucune" if manquants == 0 else f"{manquants} tx en attente/absentes")
    if args.json:
        with open(args.json, "w", encoding="utf-8") as f:
            json.dump(res, f, indent=2)
    spark.stop()
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
