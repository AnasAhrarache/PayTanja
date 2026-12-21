"""Définition des tables Iceberg (catalogue `lake`, type hadoop, comme au cours).

Créées de façon idempotente (IF NOT EXISTS) par le streaming, le batch et le bootstrap.
"""

BRONZE_TX = "lake.bronze.transactions"
BRONZE_ALERTES = "lake.bronze.alertes"
SILVER_TX = "lake.silver.transactions"
GOLD_KPI = "lake.gold.kpi_jour_ville"
GOLD_MOYENNE = "lake.gold.moyenne_carte"

# Règles de l'énoncé, puis notre variante de la rafale à seuil propre à chaque carte
REGLES_ENONCE = ("montant_anormal", "rafale", "voyage_impossible", "commercant_risque")
REGLES = REGLES_ENONCE + ("rafale_adaptative",)
# Type de fraude injectée que chaque règle cherche (évaluation)
SCENARIO = {r: "rafale" if r == "rafale_adaptative" else r for r in REGLES}

DDL = [
    "CREATE NAMESPACE IF NOT EXISTS lake.bronze",
    "CREATE NAMESPACE IF NOT EXISTS lake.silver",
    "CREATE NAMESPACE IF NOT EXISTS lake.gold",
    # Bronze : copie fidèle de Kafka, une ligne par tx_id (MERGE), partitionnement caché par jour
    f"""CREATE TABLE IF NOT EXISTS {BRONZE_TX} (
        tx_id STRING NOT NULL, carte_id STRING, montant DOUBLE, ville STRING,
        lat DOUBLE, lon DOUBLE, commercant_id STRING, ts TIMESTAMP,
        fraude_injectee BOOLEAN, type_fraude STRING, scenario_id STRING,
        kafka_partition INT, kafka_offset BIGINT, kafka_ts TIMESTAMP, ingestion_ts TIMESTAMP)
      USING iceberg PARTITIONED BY (days(ts))
      TBLPROPERTIES ('format-version'='2', 'write.merge.mode'='merge-on-read',
                     'write.metadata.delete-after-commit.enabled'='true',
                     'write.metadata.previous-versions-max'='50')""",
    # Alertes : une ligne par (tx_id, regle) ; kafka_ts = instant d'écriture dans le topic alertes
    f"""CREATE TABLE IF NOT EXISTS {BRONZE_ALERTES} (
        tx_id STRING NOT NULL, regle STRING NOT NULL, score DOUBLE, carte_id STRING,
        ts TIMESTAMP, ts_alerte TIMESTAMP, kafka_ts TIMESTAMP, montant DOUBLE, ville STRING,
        commercant_id STRING, details STRING, ingestion_ts TIMESTAMP)
      USING iceberg PARTITIONED BY (days(ts))
      TBLPROPERTIES ('format-version'='2', 'write.merge.mode'='merge-on-read',
                     'write.metadata.delete-after-commit.enabled'='true',
                     'write.metadata.previous-versions-max'='50')""",
    # Silver : transactions nettoyées (dédoublonnées, typées) + indicateurs d'alerte par règle
    f"""CREATE TABLE IF NOT EXISTS {SILVER_TX} (
        tx_id STRING, carte_id STRING, montant DOUBLE, ville STRING, lat DOUBLE, lon DOUBLE,
        commercant_id STRING, ts TIMESTAMP, jour DATE, heure INT,
        fraude_injectee BOOLEAN, type_fraude STRING, scenario_id STRING,
        alerte_montant_anormal BOOLEAN, alerte_rafale BOOLEAN,
        alerte_voyage_impossible BOOLEAN, alerte_commercant_risque BOOLEAN,
        latence_alerte_ms BIGINT, alerte_rafale_adaptative BOOLEAN)
      USING iceberg PARTITIONED BY (jour)
      TBLPROPERTIES ('format-version'='2')""",
    f"""CREATE TABLE IF NOT EXISTS {GOLD_KPI} (
        jour DATE, ville STRING, nb_transactions BIGINT, montant_total DOUBLE,
        nb_alertes_montant_anormal BIGINT, nb_alertes_rafale BIGINT,
        nb_alertes_voyage_impossible BIGINT, nb_alertes_commercant_risque BIGINT,
        calcule_le TIMESTAMP, nb_alertes_rafale_adaptative BIGINT)
      USING iceberg PARTITIONED BY (jour)
      TBLPROPERTIES ('format-version'='2')""",
    f"""CREATE TABLE IF NOT EXISTS {GOLD_MOYENNE} (
        carte_id STRING, montant_moyen DOUBLE, nb_transactions BIGINT,
        nb_1min_moyen DOUBLE, nb_1min_ecart_type DOUBLE, seuil_rafale DOUBLE,
        jour_reference DATE, calcule_le TIMESTAMP)
      USING iceberg
      TBLPROPERTIES ('format-version'='2')""",
]


# Colonnes ajoutées après la première version : évolution de schéma Iceberg, sans réécriture
AJOUTS = {SILVER_TX: ("alerte_rafale_adaptative", "BOOLEAN"),
          GOLD_KPI: ("nb_alertes_rafale_adaptative", "BIGINT")}


def creer_tables(spark) -> None:
    for ddl in DDL:
        spark.sql(ddl)
    for table, (colonne, type_sql) in AJOUTS.items():
        if colonne not in spark.table(table).columns:
            spark.sql(f"ALTER TABLE {table} ADD COLUMN {colonne} {type_sql}")
