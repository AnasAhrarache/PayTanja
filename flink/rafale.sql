-- Bonus : règle « rafale » réécrite en Flink SQL (Flink 1.20), pour comparer la latence avec Spark.
-- Même sémantique que le job Spark : fenêtre GLISSANTE ancrée sur chaque transaction
-- (OVER ... RANGE BETWEEN INTERVAL '1' MINUTE PRECEDING AND CURRENT ROW), en event time.
-- Différence : pas de suppression des alertes répétées dans un même épisode (une alerte pour
-- chaque transaction au-delà de la 5e), ce qui suffit pour une mesure de latence.
SET 'table.local-time-zone' = 'UTC';
SET 'pipeline.name' = 'paytanja-rafale-flink';
SET 'execution.checkpointing.interval' = '10s';
SET 'table.exec.source.idle-timeout' = '5s';

CREATE TABLE transactions (
  tx_id STRING,
  carte_id STRING,
  montant DOUBLE,
  ville STRING,
  commercant_id STRING,
  ts STRING,
  ts_evt AS TO_TIMESTAMP(REPLACE(REPLACE(ts, 'T', ' '), 'Z', ''), 'yyyy-MM-dd HH:mm:ss.SSS'),
  -- watermark : 1 s de retard toléré (les opérateurs OVER en event time attendent le watermark
  -- pour trier les lignes ; c'est ce délai qui fixe la latence minimale de Flink ici)
  WATERMARK FOR ts_evt AS ts_evt - INTERVAL '1' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'transactions',
  'properties.bootstrap.servers' = 'kafka-1:19092,kafka-2:19092,kafka-3:19092',
  'properties.group.id' = 'flink-rafale',
  'scan.startup.mode' = 'latest-offset',
  'format' = 'json',
  'json.ignore-parse-errors' = 'true'
);

CREATE TABLE alertes_flink (
  tx_id STRING,
  regle STRING,
  score DOUBLE,
  carte_id STRING,
  ts STRING,
  nb_1min BIGINT,
  -- horodatage Kafka de l'alerte = instant d'écriture (sinon Flink écrirait l'event time)
  ts_kafka TIMESTAMP_LTZ(3) METADATA FROM 'timestamp'
) WITH (
  'connector' = 'kafka',
  'topic' = 'alertes_flink',
  'properties.bootstrap.servers' = 'kafka-1:19092,kafka-2:19092,kafka-3:19092',
  'format' = 'json',
  'sink.delivery-guarantee' = 'at-least-once'
);

INSERT INTO alertes_flink
SELECT tx_id, 'rafale', 1.0, carte_id, ts, nb_1min, CURRENT_TIMESTAMP
FROM (
  SELECT tx_id, carte_id, ts,
         COUNT(*) OVER (PARTITION BY carte_id ORDER BY ts_evt
                        RANGE BETWEEN INTERVAL '1' MINUTE PRECEDING AND CURRENT ROW) AS nb_1min
  FROM transactions
)
WHERE nb_1min > 5;
