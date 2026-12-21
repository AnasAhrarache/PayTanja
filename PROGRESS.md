# PROGRESS — PayTanja (mémoire de travail du projet)

> Relire ce fichier avant chaque phase. Une case n'est cochée qu'après vérification **en exécutant** la commande correspondante.

## Inventaire (phase 0)

- Matériel de cours trouvé localement dans `D:\Master SITBD\S3\zili\` : uniquement `tp1` (Hadoop). **Aucun** `producteur.py`, `docker-compose`, DAG chap. 8 ni notes TP2 sur le disque.
- Reconstruits à partir du site du cours (hzili.notion.site, pages « Big Data & Clusters Distribués », chap. 5 et chap. 8) :
  - `docker-compose` du cours : `apache/kafka:4.4.0` ×3 (KRaft, `--profile kafka`, ports 9092/9094/9095, listener interne `kafka-N:19092`), `cassandra:5.0` (`cassandra-1`, DC `dc_tanger`, `--profile cassandra`).
  - `producteur.py` (chap. 5) : confluent-kafka, `acks=all`, `enable.idempotence=True`, `zstd`, `linger.ms=20`, clé `carte_id`.
  - DAG chap. 8 (`airflow.sdk`, `@task.bash`, `spark-submit`) + `controle_qualite.py` (sortie code ≠ 0).
  - Config Iceberg chap. 4/8 : catalogue `lake`, `type=hadoop`, warehouse `/home/etudiant/lakehouse/warehouse`, runtime `iceberg-spark-runtime-4.1_2.13:1.12.0`.
- Machine : 23 Go RAM physique (Docker Desktop/WSL2 : 12 Go alloués, 16 CPU), D: 43 Go libres, Docker 29.5, Compose v5.1, Python 3.12.7, Java 21, Git 2.52, gh connecté. **LaTeX absent** (à installer). Cible de conception : 8 Go → limites mémoire sur tous les conteneurs.
- Versions retenues : Spark (pyspark) 4.1.4, Iceberg 1.12.0, Kafka 4.4.0, Cassandra 5.0, Airflow 3.3.2, Flink 1.20 (bonus).

## Checklist finale (grille d'évaluation)

- [x] Ingestion Kafka correcte : 6 partitions, RF 3, clé `carte_id`, acks=all, idempotence (2 pts)
- [x] 2 règles streaming en event time + watermark, correctes, alerte < 5 s mesurée (4 pts) — p95 3,9 s
- [x] Modélisation Cassandra (20 dernières) + RF/cohérence prod justifiés (2 pts)
- [x] Iceberg Bronze + alertes sans doublon après redémarrage, prouvé par un test (2 pts) — `scripts/test_redemarrage.sh`, `docs/resultats/redemarrage.json`
- [x] DAG Airflow idempotent avec contrôle qualité bloquant, Gold complet (2 pts) — `scripts/test_dag.sh`, `docs/resultats/test_dag_2026-12-10.txt`
- [x] Précision/rappel par règle + analyse critique 10 lignes (2 pts)
- [x] Qualité du code, README français, installation une commande, reproductible (2 pts)
- [x] Rapport LaTeX (4 pts)
- [x] Bonus : voyage impossible, commerçant à risque, dashboard, pseudonymisation + note 09-08, Flink SQL + latence, MLlib
- [x] Déclaration d'usage de l'IA dans README et rapport
- [x] Script de démo prêt (`run.ps1 demo`, `docs/DEMO.md`)
- [ ] Démo répétée par le binôme

## Phases

- [x] Phase 1 — pile + topics + producteur + Bronze (MERGE) + Cassandra + test arrêt/redémarrage
- [x] Phase 2 — règles obligatoires + topic `alertes` + table Iceberg alertes + latence
- [x] Phase 3 — DAG Airflow + contrôle qualité + Gold + rafraîchissement Gold + bootstrap
- [x] Phase 4 — évaluation précision/rappel + analyse critique
- [x] Phase 5 — bonus
- [x] Phase 6 — README, schémas, rapport, script de démo
- [x] Phase 7 — vérification finale depuis un état propre

## Journal

- 2026-12-11 : inventaire, choix de pile.
- 2026-12-11 : phase 1 vérifiée — topics (6 part., RF 3, min ISR 2), producteur 25 tx/s, Bronze MERGE, Cassandra 20 dernières (ordre décroissant vérifié), test kill -9 : 0 doublon, 0 perte (210 689 = 129 600 historique + 81 089 Kafka).
- 2026-12-11 : phase 2 vérifiée — 4 règles, alertes Kafka + Iceberg (MERGE tx_id+regle). Latence Kafka->Kafka p50 2,4 s, p95 3,9 s, p99 4,7 s, 99,4 % < 5 s (trigger 0 s, état mémoire 4 partitions, alertes construites sur le driver).
- PROBLÈME MACHINE : horloge Windows +13,175 s vs NTP, service w32time arrêté -> sauts d'horloge dans la VM Docker. Contourné par commun/horloge.py + trigger 0 s. À signaler à l'utilisateur (correctif : `Start-Service w32time; w32tm /resync` en admin).
- Constat rafale : ~1,9 alerte/s de faux positifs (Poisson λ=2,4 tx/min/carte, imposé par 20 tx/s et 500 cartes) -> analyse critique.
- 2026-12-11 : phase 3 vérifiée — DAG : 2 exécutions → empreintes identiques (après passage des sommes/moyennes Gold en decimal(18,2) : le double donnait des moyennes différentes au dernier bit) ; erreurs injectées → controle_qualite failed, silver_vers_gold upstream_failed, Gold même snapshot ; retrait → retour à l'état sain. LEÇON : ne jamais modifier un script bash pendant qu'il s'exécute.
- 2026-12-11 : LaTeX : MiKTeX inscrit au registre mais fichiers absents → compilation du rapport dans un conteneur texlive/texlive.
- 2026-12-11 : phase 5 — MLlib : AUC-PR 0,62, seuil 0,9 → précision 58,5 %, rappel 58,8 % (règles : 10,7 % / 56,7 %). Flink : zstd-jni manquant (topic en zstd) → ajouté ; rafale p50 1 708 ms / p95 2 237 ms contre Spark 2 435 / 3 552 ms. Note loi 09-08 écrite. Captures du tableau de bord : à faire en phase 7.
- 2026-12-11 : phase 7 — vérification finale depuis un état vide (nettoyer + .env supprimé + up) : up 137 s ; 25,3 tx/s ; 23 tests OK ; latence p50 2,50 s / p95 3,61 s / 100 % < 5 s ; Cassandra 20 lignes décroissantes ; kill → 0 doublon 0 perte (140 686 = 129 600 + 11 086) ; DAG idempotent + contrôle bloquant + retour sain ; évaluation sur 30 908 tx ; mémoire ≈ 4,9 Gio ; captures dans docs/captures. Rafales manquées (6/27) expliquées par la déduplication d'épisode (alerte de fond 20–80 s avant).
- 2026-12-16 : nom du binôme ajouté (Mohamed Ait Ezzaouite). Reste pour l'utilisateur : répéter la démo, resynchroniser l'horloge Windows (w32tm /resync en admin).
- 2026-12-21 : tableau de bord refait en cinq pages ; injection des 4 fraudes par clics réels : 2,4 à 3,4 s ; Kafka et Cassandra arrêtés : bandeaux, aucune page en erreur. `restart: unless-stopped` sur les services permanents.
- 2026-12-21 : rafale adaptative (k = 2,5 choisi sur les 11 et 16 décembre) et scores gradués. L'ancien test `score == 1.0` devient `0 < score <= 1`. 32 tests.
- 2026-12-21 : vérification finale depuis un état vide : nettoyer + up 156 s ; 25 tx/s ; p50 2,46 s, p95 3,60 s, 100 % < 5 s ; kill → 0 doublon, 0 perte (142 792 = 129 600 + 13 192) ; DAG idempotent et bloquant ; mémoire ≈ 4,8 Gio ; évaluation sur 61 806 tx : précision d'ensemble 10,8 % → 33,5 % avec la variante. Horloge Windows synchronisée (0,04 s).
- 2026-12-21 : constat : voyage impossible 88,3 % / 82,8 % sur 40 min (100 % sur 20 min le 11) : déduplication de 30 min, 36 erreurs sur 36 expliquées.
