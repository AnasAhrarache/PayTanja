"""Silver -> Gold (tâche 3 du DAG).

1. lake.gold.kpi_jour_ville : par jour et par ville, nombre de transactions, montant
   total et nombre d'alertes par règle. Idempotent : partition `jour` remplacée.
2. lake.gold.moyenne_carte : montant moyen habituel de chaque carte sur les 30 jours
   précédant (inclus) la date traitée. Lue par le job de streaming (règle montant).
   Idempotent : table entièrement remplacée (createOrReplace -> nouveau snapshot,
   détecté par le streaming).

Pollution de la moyenne par les fraudes : on EXCLUT du calcul les transactions qui ont
déclenché une alerte « montant anormal » (on ne peut pas utiliser fraude_injectee,
réservé à l'évaluation). Sans cela, une fraude de 30x la moyenne gonfle la moyenne de la
carte et masque la fraude suivante. Limite : une fraude non détectée reste incluse.

  spark-submit batch/gold_kpi.py --date 2026-12-11
"""
import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from commun.tables import GOLD_KPI, GOLD_MOYENNE, REGLES, SILVER_TX, creer_tables  # noqa: E402

JOURS_HISTORIQUE = 30


def executer(spark: SparkSession, jour: str) -> None:
    creer_tables(spark)
    d = F.lit(jour).cast("date")
    silver = spark.table(SILVER_TX)

    kpi = (silver.where(F.col("jour") == d).groupBy("jour", "ville").agg(
        F.count("*").alias("nb_transactions"),
        F.sum(F.col("montant").cast("decimal(18,2)")).cast("double").alias("montant_total"),
        *[F.sum(F.col(f"alerte_{r}").cast("long")).alias(f"nb_alertes_{r}") for r in REGLES])
        .withColumn("calcule_le", F.current_timestamp()))
    kpi.writeTo(GOLD_KPI).overwritePartitions()

    moyennes = (silver.where(F.col("jour").between(F.date_sub(d, JOURS_HISTORIQUE - 1), d))
                .where(~F.col("alerte_montant_anormal"))
                # moyenne en DÉCIMAL exact : une somme de doubles dépend de l'ordre des
                # partitions -> résultat non reproductible au centime près (idempotence).
                .groupBy("carte_id").agg(F.round(F.avg(F.col("montant").cast("decimal(18,2)")), 2)
                                         .cast("double").alias("montant_moyen"),
                                         F.count("*").alias("nb_transactions"))
                .withColumn("jour_reference", d)
                .withColumn("calcule_le", F.current_timestamp()))
    moyennes.writeTo(GOLD_MOYENNE).createOrReplace()

    print(f"Gold {jour} : {spark.table(GOLD_KPI).where(F.col('jour') == d).count()} lignes KPI, "
          f"{spark.table(GOLD_MOYENNE).count()} cartes avec une moyenne")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", required=True)
    jour = ap.parse_args().date
    spark = SparkSession.builder.appName(f"gold-{jour}").getOrCreate()
    executer(spark, jour)
    spark.stop()
