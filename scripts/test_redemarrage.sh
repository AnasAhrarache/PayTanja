#!/usr/bin/env bash
# Test d'arrêt brutal / redémarrage du job de streaming (aucune perte, aucun doublon).
#  1. le générateur tourne ; on tue le job Spark avec SIGKILL (docker kill = panne franche) ;
#  2. on attend (les transactions s'accumulent dans Kafka), puis on relance le job :
#     il reprend aux offsets de son checkpoint et rejoue le micro-batch non validé ;
#  3. on arrête le générateur, on laisse le job rattraper son retard ;
#  4. on compare Kafka, Bronze et les alertes : 0 doublon, 0 transaction manquante.
# Usage : ./scripts/test_redemarrage.sh [docs/resultats/redemarrage.json]
set -euo pipefail
cd "$(dirname "$0")/.."
SORTIE="${1:-docs/resultats/redemarrage.json}"
export MSYS_NO_PATHCONV=1

echo "== état avant la panne"
docker compose run --rm -T outils python scripts/verifier_doublons.py || true

echo "== docker kill spark-streaming (SIGKILL, en plein traitement)"
docker kill spark-streaming
sleep 30
echo "== redémarrage du job (le générateur a continué à produire pendant 30 s)"
docker compose --profile streaming up -d spark-streaming
sleep 60
echo "== arrêt du générateur puis rattrapage"
docker compose stop generateur
sleep 75
docker compose run --rm -T outils python scripts/verifier_doublons.py --json "$SORTIE"
echo "Résultat enregistré dans $SORTIE"
echo "== redémarrage du générateur"
docker compose --profile generateur up -d generateur
