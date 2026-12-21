"""Extraits réels du lakehouse Iceberg pour le rapport (docs/resultats/extraits_lakehouse.txt).

Usage : docker compose run --rm -T outils spark-submit scripts/extraits_lakehouse.py --date 2026-12-11
"""
import argparse
import contextlib
import io

from pyspark.sql import SparkSession


def montrer(spark, titre, sql, n=20):
    tampon = io.StringIO()
    with contextlib.redirect_stdout(tampon):
        spark.sql(sql).show(n, truncate=False)
    return f"### {titre}\n{sql.strip()}\n\n{tampon.getvalue()}\n"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", required=True)
    ap.add_argument("--sortie", default="docs/resultats/extraits_lakehouse.txt")
    a = ap.parse_args()
    spark = SparkSession.builder.appName("extraits-lakehouse").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    j = a.date
    blocs = [
        montrer(spark, "Volumétrie des tables", """
SELECT 'bronze.transactions' AS table_iceberg, count(*) AS lignes FROM lake.bronze.transactions
UNION ALL SELECT 'bronze.alertes', count(*) FROM lake.bronze.alertes
UNION ALL SELECT 'silver.transactions', count(*) FROM lake.silver.transactions
UNION ALL SELECT 'gold.kpi_jour_ville', count(*) FROM lake.gold.kpi_jour_ville
UNION ALL SELECT 'gold.moyenne_carte', count(*) FROM lake.gold.moyenne_carte"""),
        montrer(spark, f"Gold : indicateurs par jour et par ville ({j})",
                f"SELECT * FROM lake.gold.kpi_jour_ville WHERE jour = DATE'{j}' ORDER BY ville"),
        montrer(spark, "Gold : profil par carte, montant moyen et seuil de rafale (5 premières cartes)",
                "SELECT * FROM lake.gold.moyenne_carte ORDER BY carte_id LIMIT 5"),
        montrer(spark, "Gold : distribution des seuils de rafale",
                "SELECT round(min(seuil_rafale), 1) AS min, round(percentile(seuil_rafale, 0.5), 1) AS mediane, "
                "round(percentile(seuil_rafale, 0.9), 1) AS p90, round(max(seuil_rafale), 1) AS max, "
                "count_if(seuil_rafale > 5) AS cartes_au_dessus_de_5 FROM lake.gold.moyenne_carte"),
        montrer(spark, f"Silver : une transaction par règle déclenchée ({j})", f"""
SELECT tx_id, carte_id, montant, ville, ts, type_fraude,
       alerte_montant_anormal AS a_montant, alerte_rafale AS a_rafale,
       alerte_voyage_impossible AS a_voyage, alerte_commercant_risque AS a_comm,
       alerte_rafale_adaptative AS a_adaptative
FROM (SELECT *, row_number() OVER (PARTITION BY type_fraude ORDER BY ts) AS r
      FROM lake.silver.transactions
      WHERE jour = DATE'{j}' AND fraude_injectee
        AND (alerte_montant_anormal OR alerte_rafale OR alerte_voyage_impossible OR alerte_commercant_risque))
WHERE r = 1"""),
        montrer(spark, "Alertes Iceberg par règle (table dédoublonnée par MERGE)",
                "SELECT regle, count(*) AS alertes, count(DISTINCT tx_id) AS tx_distincts "
                "FROM lake.bronze.alertes GROUP BY regle ORDER BY alertes DESC"),
        montrer(spark, "Historique des snapshots Iceberg de gold.kpi_jour_ville (5 derniers)",
                "SELECT committed_at, snapshot_id, operation, summary['added-records'] AS ajoutees, "
                "summary['deleted-records'] AS supprimees FROM lake.gold.kpi_jour_ville.snapshots "
                "ORDER BY committed_at DESC LIMIT 5"),
        montrer(spark, "Fichiers de données de bronze.transactions par partition (5 dernières)",
                "SELECT partition, record_count, file_count FROM lake.bronze.transactions.partitions "
                "ORDER BY partition DESC LIMIT 5"),
    ]
    with open(a.sortie, "w", encoding="utf-8") as f:
        f.write("".join(blocs))
    print("".join(blocs))


if __name__ == "__main__":
    main()
