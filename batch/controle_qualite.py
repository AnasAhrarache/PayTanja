"""Contrôle qualité BLOQUANT de Silver (tâche 2 du DAG), repris du chapitre 8.

Le job lit la table Iceberg Silver par le catalogue et sort avec un code non nul si
un contrôle échoue : la tâche Airflow échoue et silver_vers_gold n'est pas exécutée
(Gold n'est donc pas mis à jour avec des données fausses).

Contrôles : volume non vide, valeurs nulles, doublons de tx_id, montants positifs,
villes valides (référentiel), coordonnées cohérentes avec la ville.

  spark-submit batch/controle_qualite.py --date 2026-12-11
"""
import argparse
import json
import os
import sys
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from commun.referentiel import VILLES  # noqa: E402
from commun.tables import SILVER_TX  # noqa: E402

COLONNES_OBLIGATOIRES = ["tx_id", "carte_id", "montant", "ville", "commercant_id", "ts"]


def controler(spark: SparkSession, jour: str) -> list[str]:
    tx = spark.table(SILVER_TX).filter(F.col("jour") == F.lit(jour).cast("date")).cache()
    erreurs = []
    nb = tx.count()
    if nb == 0:
        erreurs.append(f"aucune transaction en Silver pour le {jour}")
    for c in COLONNES_OBLIGATOIRES:
        n = tx.where(F.col(c).isNull()).count()
        if n:
            erreurs.append(f"{n} valeurs nulles dans {c}")
    if nb != tx.select("tx_id").distinct().count():
        erreurs.append("doublons de tx_id")
    n = tx.where(F.col("montant") <= 0).count()
    if n:
        erreurs.append(f"{n} montants négatifs ou nuls")
    n = tx.where(~F.col("ville").isin(list(VILLES))).count()
    if n:
        erreurs.append(f"{n} villes hors référentiel")
    ref = spark.createDataFrame([(v, la, lo) for v, (la, lo) in VILLES.items()], "ville string, rlat double, rlon double")
    n = (tx.join(ref, "ville").where((F.abs(F.col("lat") - F.col("rlat")) > 0.01) |
                                     (F.abs(F.col("lon") - F.col("rlon")) > 0.01)).count())
    if n:
        erreurs.append(f"{n} coordonnées incohérentes avec la ville")
    print(f"Contrôle qualité {jour} : {nb} transactions examinées")
    tx.unpersist()
    enregistrer(jour, nb, erreurs)
    return erreurs


def enregistrer(jour: str, nb: int, erreurs: list[str]) -> None:
    """Résultat du dernier contrôle, affiché par le tableau de bord (page Indicateurs)."""
    dossier = os.path.join(os.environ.get("LAKEHOUSE", "/home/etudiant/lakehouse"), "etat")
    os.makedirs(dossier, exist_ok=True)
    temporaire = os.path.join(dossier, "controle_qualite.json.tmp")
    with open(temporaire, "w", encoding="utf-8") as f:
        json.dump({"jour": jour, "transactions": nb, "ok": not erreurs, "erreurs": erreurs,
                   "quand": datetime.now(timezone.utc).isoformat()}, f, ensure_ascii=False)
    os.replace(temporaire, temporaire[:-4])          # remplacement atomique


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", required=True)
    jour = ap.parse_args().date
    spark = SparkSession.builder.appName(f"controle-qualite-{jour}").getOrCreate()
    erreurs = controler(spark, jour)
    spark.stop()
    if erreurs:
        print("CONTRÔLE QUALITÉ ÉCHOUÉ :", "; ".join(erreurs), file=sys.stderr)
        sys.exit(1)
    print(f"Contrôle qualité OK le {jour}")
