"""Démonstration du contrôle qualité bloquant : insère des transactions invalides en Bronze.

Insère, pour le jour donné, une transaction de montant négatif et une transaction dans une
ville hors référentiel (« Atlantis »). Après `bronze_vers_silver`, le contrôle qualité échoue
et `silver_vers_gold` n'est pas exécutée : Gold garde sa version précédente.
`--retirer` supprime ces lignes (tx_id préfixés QUALITE-) pour revenir à l'état sain.

  spark-submit scripts/injecter_erreur_qualite.py --date 2026-12-11 [--retirer]
"""
import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.sql import SparkSession  # noqa: E402

from commun.tables import BRONZE_TX  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--date", required=True)
ap.add_argument("--retirer", action="store_true")
args = ap.parse_args()
spark = SparkSession.builder.appName("injecter-erreur-qualite").getOrCreate()
if args.retirer:
    # Prédicat limité à la partition du jour : pas de conflit de validation Iceberg avec les
    # fichiers que le streaming ajoute en parallèle dans la partition du jour courant.
    import time
    for essai in range(5):
        try:
            spark.sql(f"""DELETE FROM {BRONZE_TX} WHERE tx_id LIKE 'QUALITE-%'
                          AND ts >= TIMESTAMP '{args.date} 00:00:00'
                          AND ts < TIMESTAMP '{args.date} 00:00:00' + INTERVAL 1 DAY""")
            break
        except Exception as e:  # conflit de commit concurrent : on réessaie
            print(f"essai {essai + 1} : conflit ({type(e).__name__}), nouvel essai", flush=True)
            time.sleep(3)
    print("Lignes invalides retirées de Bronze.")
else:
    spark.sql(f"""INSERT INTO {BRONZE_TX} VALUES
      ('QUALITE-1', 'C9999', -50.0, 'Tanger', 35.7595, -5.834, 'M001', TIMESTAMP '{args.date} 12:00:00',
       false, NULL, NULL, NULL, NULL, NULL, current_timestamp()),
      ('QUALITE-2', 'C9999', 120.0, 'Atlantis', 0.0, 0.0, 'M001', TIMESTAMP '{args.date} 12:00:01',
       false, NULL, NULL, NULL, NULL, NULL, current_timestamp())""")
    print(f"2 transactions invalides insérées en Bronze pour le {args.date}.")
spark.stop()
