"""Tests Spark (à lancer dans le conteneur outils : ./run.ps1 tests).

* idempotence du MERGE Iceberg (rejeu d'un micro-batch après redémarrage).
"""
import shutil
import tempfile
from datetime import datetime

import pytest

pyspark = pytest.importorskip("pyspark")
from pyspark.sql import SparkSession  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    entrepot = tempfile.mkdtemp(prefix="lake-test-")
    s = (SparkSession.builder.master("local[2]").appName("tests")
         .config("spark.sql.catalog.lake.warehouse", entrepot)
         .config("spark.sql.shuffle.partitions", "2").getOrCreate())
    yield s
    s.stop()
    shutil.rmtree(entrepot, ignore_errors=True)


def _lot(spark, ids):
    lignes = [(i, "C1", 10.0, datetime(2026, 12, 1, 10, 0, k)) for k, i in enumerate(ids)]
    return spark.createDataFrame(lignes, "tx_id string, carte_id string, montant double, ts timestamp")


def test_merge_idempotent_apres_rejeu(spark):
    spark.sql("CREATE TABLE IF NOT EXISTS lake.test.bronze (tx_id string, carte_id string, "
              "montant double, ts timestamp) USING iceberg PARTITIONED BY (days(ts))")
    merge = ("MERGE INTO lake.test.bronze t USING lot s ON t.tx_id = s.tx_id AND t.ts = s.ts "
             "WHEN NOT MATCHED THEN INSERT *")
    _lot(spark, ["a", "b", "c"]).createOrReplaceTempView("lot")
    spark.sql(merge)
    # rejeu du même lot (redémarrage sans commit du checkpoint) + un lot qui chevauche
    spark.sql(merge)
    _lot(spark, ["a", "b", "c"]).union(_lot(spark, ["d"])).createOrReplaceTempView("lot")
    spark.sql(merge)
    t = spark.table("lake.test.bronze")
    assert t.count() == 4
    assert t.select("tx_id").distinct().count() == 4
