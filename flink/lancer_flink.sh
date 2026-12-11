#!/usr/bin/env bash
# Bonus Flink : démarre Flink 1.20, soumet la règle rafale en Flink SQL, puis mesure en même
# temps la latence des alertes « rafale » de Spark (topic alertes) et de Flink (alertes_flink).
# Sur 8 Go : arrêter Airflow avant (./run.ps1 down ou docker compose stop airflow).
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
DUREE="${1:-180}"

docker compose --profile flink up -d --build flink-jobmanager flink-taskmanager
echo "Attente de Flink..."
for i in $(seq 1 30); do curl -sf localhost:8081/overview > /dev/null && break; sleep 3; done
# Une seule instance du job
if curl -s localhost:8081/jobs/overview | grep -q '"state":"RUNNING"'; then
  echo "Job Flink déjà en cours."
else
  docker exec flink-jobmanager ./bin/sql-client.sh -f /opt/paytanja-flink/rafale.sql | tail -5
fi
sleep 20
echo "Mesure simultanée pendant ${DUREE} s..."
docker compose run --rm -T client python evaluation/latence.py --topic alertes --regle rafale \
  --duree "$DUREE" --sortie docs/resultats/latence_rafale_spark.json > /tmp/lat_spark.log 2>&1 &
docker compose run --rm -T client python evaluation/latence.py --topic alertes_flink \
  --duree "$DUREE" --sortie docs/resultats/latence_rafale_flink.json > /tmp/lat_flink.log 2>&1 &
wait
PYTHONUTF8=1 python - <<'EOF'
import json
s = json.load(open("docs/resultats/latence_rafale_spark.json"))["latence_kafka_a_kafka"]
f = json.load(open("docs/resultats/latence_rafale_flink.json"))["latence_kafka_a_kafka"]
lignes = ["| Moteur (règle rafale) | Alertes | p50 | p95 | p99 | max |", "|---|---:|---:|---:|---:|---:|"]
for nom, d in (("Spark Structured Streaming (micro-batch)", s), ("Flink SQL (OVER, event time)", f)):
    if not d.get("n"):
        lignes.append(f"| {nom} | 0 | aucune alerte mesurée (voir les logs du job) | | | |")
        continue
    lignes.append(f"| {nom} | {d['n']} | {d['p50_ms']} ms | {d['p95_ms']} ms | {d['p99_ms']} ms | {d['max_ms']} ms |")
txt = "\n".join(lignes) + "\n"
print(txt)
open("docs/resultats/latence_spark_vs_flink.md", "w", encoding="utf-8").write(txt)
EOF
