"""Bronze -> Silver pour un jour donné (tâche 1 du DAG).

Silver = transactions du jour dédoublonnées sur tx_id, typées, enrichies (jour, heure)
et jointes aux alertes (un booléen par règle + latence de la première alerte).

Idempotence : la partition `jour` est entièrement REMPLACÉE (overwritePartitions,
écrasement dynamique de partition) : relancer le même jour donne le même résultat.
Silver ne filtre PAS les lignes invalides : c'est le contrôle qualité qui les détecte
et bloque la publication de Gold.

  spark-submit batch/silver_transactions.py --date 2026-12-11
"""
import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.window import Window  # noqa: E402

from commun.tables import BRONZE_ALERTES, BRONZE_TX, REGLES, SILVER_TX, creer_tables  # noqa: E402


def executer(spark: SparkSession, jour: str) -> int:
    creer_tables(spark)
    d = F.lit(jour).cast("date")
    bronze = spark.table(BRONZE_TX).where(F.to_date("ts") == d)
    # Dédoublonnage défensif (Bronze est déjà unique grâce au MERGE) : on garde la 1re ingestion
    w = Window.partitionBy("tx_id").orderBy(F.col("ingestion_ts").asc_nulls_last())
    tx = (bronze.withColumn("_r", F.row_number().over(w)).where("_r = 1").drop("_r"))

    alertes = spark.table(BRONZE_ALERTES).where(F.to_date("ts").between(F.date_sub(d, 1), F.date_add(d, 1)))
    pivot = alertes.groupBy("tx_id").agg(
        *[F.max(F.when(F.col("regle") == r, True).otherwise(False)).alias(f"alerte_{r}") for r in REGLES],
        F.min((F.col("kafka_ts").cast("double") - F.col("ts").cast("double")) * 1000)
        .cast("long").alias("latence_alerte_ms"))

    silver = (tx.join(pivot, "tx_id", "left")
              .select("tx_id", "carte_id", "montant", "ville", "lat", "lon", "commercant_id", "ts",
                      F.to_date("ts").alias("jour"), F.hour("ts").alias("heure"),
                      "fraude_injectee", "type_fraude", "scenario_id",
                      *[F.coalesce(F.col(f"alerte_{r}"), F.lit(False)).alias(f"alerte_{r}") for r in REGLES],
                      "latence_alerte_ms"))
    silver.writeTo(SILVER_TX).overwritePartitions()
    n = spark.table(SILVER_TX).where(F.col("jour") == d).count()
    print(f"Silver {jour} : {n} transactions")
    return n


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", required=True)
    jour = ap.parse_args().date
    spark = SparkSession.builder.appName(f"silver-{jour}").getOrCreate()
    executer(spark, jour)
    spark.stop()
