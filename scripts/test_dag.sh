#!/usr/bin/env bash
# Test du DAG Airflow : idempotence + contrôle qualité bloquant.
#  1. exécute le DAG deux fois pour le même jour -> empreintes Silver/Gold identiques ;
#  2. insère des lignes invalides en Bronze, ré-exécute : controle_qualite échoue,
#     silver_vers_gold n'est pas lancée -> Gold identique (même empreinte, même snapshot) ;
#  3. retire les lignes invalides et ré-exécute pour revenir à l'état sain.
# Prérequis : conteneur airflow démarré (./run.ps1 batch). Usage : ./scripts/test_dag.sh 2026-12-10
set -uo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
JOUR="${1:?date AAAA-MM-JJ}"
OUT="docs/resultats/test_dag_${JOUR}.txt"
mkdir -p docs/resultats
: > "$OUT"

empreinte() { docker exec airflow spark-submit /opt/paytanja/scripts/empreinte_gold.py --date "$JOUR" 2>/dev/null | grep EMPREINTE; }
dag() {
  docker exec airflow airflow dags test paytanja_quotidien "$JOUR" > /tmp/dag_test.log 2>&1
  grep -ohE "CONTRÔLE QUALITÉ ÉCHOUÉ[^\"]*|Contrôle qualité OK[^\"]*|Silver [0-9-]+ : [0-9]+ transactions|Gold [0-9-]+ : [^\"]*" /tmp/dag_test.log | sort -u
  RUN=$(docker exec airflow airflow dags list-runs paytanja_quotidien -o plain 2>/dev/null | awk 'NR>1 && /manual__/ {print $2}' | sort | tail -1)
  docker exec airflow airflow tasks states-for-dag-run paytanja_quotidien "$RUN" -o plain 2>/dev/null | awk 'NR>1 {for(i=1;i<=NF;i++) if ($i ~ /^(success|failed|upstream_failed|skipped|running)$/) st=$i; print "  tâche", $3, "->", st}'
}

echo "### Exécution 1 du DAG pour $JOUR" | tee -a "$OUT"; dag | tee -a "$OUT"
E1=$(empreinte); echo "$E1" | tee -a "$OUT"
echo "### Exécution 2 (même jour)" | tee -a "$OUT"; dag | tee -a "$OUT"
E2=$(empreinte); echo "$E2" | tee -a "$OUT"
strip() { echo "$1" | python -c "import sys,json; d=json.loads(sys.stdin.read()[10:]); [d.pop(k) for k in ('snapshot_kpi','snapshot_moyenne')]; print(json.dumps(d,sort_keys=True))"; }
if [ "$(strip "$E1")" == "$(strip "$E2")" ]; then echo "IDEMPOTENCE : OK (contenu identique)" | tee -a "$OUT"; else echo "IDEMPOTENCE : ÉCHEC" | tee -a "$OUT"; fi

echo "### Injection de lignes invalides en Bronze puis exécution 3" | tee -a "$OUT"
docker exec airflow spark-submit /opt/paytanja/scripts/injecter_erreur_qualite.py --date "$JOUR" 2>/dev/null | tee -a "$OUT"
dag | tee -a "$OUT"
E3=$(empreinte); echo "$E3" | tee -a "$OUT"
gold() { echo "$1" | python -c "import sys,json; d=json.loads(sys.stdin.read()[10:]); print(d['gold_kpi'],d['gold_moyenne'],d['snapshot_kpi'],d['snapshot_moyenne'])"; }
if [ "$(gold "$E2")" == "$(gold "$E3")" ]; then echo "CONTRÔLE BLOQUANT : OK (Gold inchangé, même snapshot)" | tee -a "$OUT"; else echo "CONTRÔLE BLOQUANT : ÉCHEC (Gold modifié)" | tee -a "$OUT"; fi

echo "### Retrait des lignes invalides et exécution 4 (retour à l'état sain)" | tee -a "$OUT"
docker exec airflow spark-submit /opt/paytanja/scripts/injecter_erreur_qualite.py --date "$JOUR" --retirer 2>/dev/null | tee -a "$OUT"
dag | tee -a "$OUT"
E4=$(empreinte); echo "$E4" | tee -a "$OUT"
if [ "$(strip "$E1")" == "$(strip "$E4")" ]; then echo "RETOUR À L'ÉTAT SAIN : OK" | tee -a "$OUT"; else echo "RETOUR À L'ÉTAT SAIN : contenu différent" | tee -a "$OUT"; fi
echo "Journal : $OUT"
