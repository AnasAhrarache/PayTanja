"""Empreinte (SHA-256) du contenu de Gold et de Silver pour un jour : sert à prouver
l'idempotence du DAG (deux exécutions du même jour -> même empreinte) et que Gold n'est
pas modifié quand le contrôle qualité échoue (même empreinte ET même snapshot).
Les colonnes techniques calcule_le (horodatage du calcul) sont exclues.

  spark-submit scripts/empreinte_gold.py --date 2026-12-10
"""
import argparse
import hashlib
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from commun.tables import GOLD_KPI, GOLD_MOYENNE, SILVER_TX  # noqa: E402


def empreinte(df) -> str:
    lignes = sorted(json.dumps(r.asDict(), default=str, sort_keys=True) for r in df.collect())
    return hashlib.sha256("\n".join(lignes).encode()).hexdigest()[:16]


ap = argparse.ArgumentParser()
ap.add_argument("--date", required=True)
args = ap.parse_args()
spark = SparkSession.builder.appName("empreinte-gold").config("spark.master", "local[2]").getOrCreate()
d = F.lit(args.date).cast("date")
kpi = spark.table(GOLD_KPI).where(F.col("jour") == d).drop("calcule_le")
moy = spark.table(GOLD_MOYENNE).drop("calcule_le")
sil = spark.table(SILVER_TX).where(F.col("jour") == d).select("tx_id", "montant", "ville")
snap = lambda t: spark.sql(f"SELECT snapshot_id FROM {t}.snapshots ORDER BY committed_at DESC LIMIT 1").collect()[0][0]  # noqa: E731
res = {"jour": args.date, "silver_lignes": sil.count(), "silver": empreinte(sil),
       "gold_kpi_lignes": kpi.count(), "gold_kpi": empreinte(kpi),
       "gold_moyenne_lignes": moy.count(), "gold_moyenne": empreinte(moy),
       "snapshot_kpi": snap(GOLD_KPI), "snapshot_moyenne": snap(GOLD_MOYENNE)}
print("EMPREINTE", json.dumps(res))
spark.stop()
