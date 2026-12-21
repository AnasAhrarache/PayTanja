#!/usr/bin/env bash
# PayTanja — script unique (Linux/macOS/Git Bash). Équivalent PowerShell : run.ps1
#   ./run.sh up          installe et démarre tout (une commande)
#   ./run.sh help        liste des commandes
set -euo pipefail
cd "$(dirname "$0")"
export MSYS_NO_PATHCONV=1          # Git Bash : ne pas réécrire les chemins /opt/... en C:/...
DC="docker compose"

env_init() {
  if [ ! -f .env ]; then
    cp .env.example .env
    CLE=$(python3 -c "import secrets;print(secrets.token_hex(32))" 2>/dev/null || python -c "import secrets;print(secrets.token_hex(32))")
    sed -i.bak "s/remplacer_par_une_cle_aleatoire_de_64_hex/$CLE/" .env && rm -f .env.bak
    echo ".env créé avec une clé de pseudonymisation aléatoire (non commitée)."
  fi
}

cmd="${1:-help}"; shift || true
case "$cmd" in
  up)
    env_init
    $DC --profile kafka --profile cassandra --profile streaming --profile generateur \
        --profile outils --profile dashboard build
    $DC --profile kafka --profile cassandra up -d          # 3 brokers + cassandra-1 + init (attend la santé)
    $DC run --rm -T outils spark-submit batch/bootstrap_historique.py --jours 3 --tx-par-seconde 0.5
    $DC --profile streaming --profile generateur --profile dashboard up -d
    echo "PayTanja démarré. Tableau de bord : http://localhost:8501 — Spark UI : http://localhost:4040"
    ;;
  demo)
    docker info >/dev/null 2>&1 || { echo "Docker ne répond pas : le démarrer, puis relancer ./run.sh demo"; exit 1; }
    if [ -z "$(docker volume ls -q -f 'name=^paytanja_lakehouse$')" ]; then ./run.sh up      # première fois
    else
      env_init
      $DC --profile kafka --profile cassandra up -d
      $DC --profile streaming --profile generateur --profile dashboard up -d
    fi
    $DC --profile batch up -d airflow
    echo "Attente du tableau de bord..."
    for _ in $(seq 60); do curl -sf http://localhost:8501/_stcore/health >/dev/null && break; sleep 2; done
    curl -sf http://localhost:8501/_stcore/health >/dev/null || { echo "Le tableau de bord ne répond pas : docker logs dashboard"; exit 1; }
    (xdg-open http://localhost:8501 || open http://localhost:8501 || start http://localhost:8501) >/dev/null 2>&1 || true
    cat <<'EOF'

PayTanja est prêt. Tableau de bord : http://localhost:8501 — Airflow : http://localhost:8080
Laisser tourner 2 à 3 minutes avant de commencer (les courbes se remplissent).

  1. Page Temps réel : injecter une rafale, un voyage impossible, un montant anormal (alerte en 2 à 5 s)
  2. Cliquer sur la carte de l'alerte : page Enquête (20 dernières transactions, Cassandra)
  3. Panne : ./run.sh redemarrage   -> 0 doublon, 0 perte (environ 4 min, parler pendant ce temps)
  4. Batch : ./run.sh dag           -> page Indicateurs : DAG, contrôle qualité, Gold (environ 2 min)
  5. Page Qualité de détection : précision, rappel, seuils ; puis page Système : ISR, retard
Script détaillé : docs/DEMO.md
EOF
    ;;
  bootstrap)  $DC run --rm -T outils spark-submit batch/bootstrap_historique.py --jours "${1:-3}" --tx-par-seconde 0.5 ;;
  fraudes)    $DC run --rm -T client python generateur/injecter.py --type "${1:-tous}" ${2:+--carte "$2"} ;;
  alertes)    docker exec -it kafka-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka-1:19092 --topic alertes ;;
  cassandra)  $DC run --rm -T client python cassandra/derniers_paiements.py "${1:-C0042}" --hote cassandra-1 ;;
  latence)    $DC run --rm -T client python evaluation/latence.py --duree "${1:-120}" --sortie docs/resultats/latence_spark.json ;;
  batch)      $DC --profile batch up -d airflow; echo "Airflow : http://localhost:8080" ;;
  dag)        docker exec airflow airflow dags test paytanja_quotidien "${1:-$(date -u +%F)}" ;;
  test-dag)   bash scripts/test_dag.sh "${1:-$(date -u -d yesterday +%F 2>/dev/null || date -u -v-1d +%F)}" ;;
  evaluer)    $DC run --rm -T outils spark-submit evaluation/precision_rappel.py ${1:+--depuis "$1"} ${2:+--a-partir-de "$2"} ;;
  mllib)      $DC run --rm -T outils spark-submit evaluation/mllib_score.py ;;
  redemarrage) bash scripts/test_redemarrage.sh ;;
  doublons)   $DC run --rm -T outils python scripts/verifier_doublons.py ;;
  tests)      $DC run --rm -T outils python -m pytest -q tests/ ;;
  flink)      bash flink/lancer_flink.sh ;;
  stats)      docker stats --no-stream --format "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.MemPerc}}" | tee docs/resultats/memoire.txt ;;
  stop-streaming) $DC stop spark-streaming generateur ;;
  start-streaming) $DC --profile streaming --profile generateur up -d ;;
  rapport)    $DC run --rm -T client python rapport/generer_valeurs.py
              docker run --rm -v "$PWD:/w" -w /w/rapport texlive/texlive:latest-medium \
                latexmk -pdf -interaction=nonstopmode -halt-on-error rapport.tex ;;
  down)       $DC --profile "*" down ;;
  nettoyer)   $DC --profile "*" down -v; echo "Volumes (lakehouse, checkpoints, airflow) supprimés." ;;
  *)
    cat <<'EOF'
Commandes : up | demo | bootstrap [jours] | fraudes [type] [carte] | alertes | cassandra [carte] |
            latence [s] | batch | dag [date] | test-dag [date] | evaluer [depuis] | mllib |
            redemarrage | doublons | tests | flink | stats | stop-streaming | start-streaming |
            rapport | down | nettoyer
EOF
    ;;
esac
