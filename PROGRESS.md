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

- [ ] Ingestion Kafka correcte : 6 partitions, RF 3, clé `carte_id`, acks=all, idempotence (2 pts)
- [ ] 2 règles streaming en event time + watermark, correctes, alerte < 5 s mesurée (4 pts)
- [ ] Modélisation Cassandra (20 dernières) + RF/cohérence prod justifiés (2 pts)
- [ ] Iceberg Bronze + alertes sans doublon après redémarrage, prouvé par un test (2 pts)
- [ ] DAG Airflow idempotent avec contrôle qualité bloquant, Gold complet (2 pts)
- [ ] Précision/rappel par règle + analyse critique 10 lignes (2 pts)
- [ ] Qualité du code, README français, installation une commande, reproductible (2 pts)
- [ ] Rapport LaTeX (4 pts)
- [ ] Bonus : voyage impossible, commerçant à risque, dashboard, pseudonymisation + note 09-08, Flink SQL + latence, MLlib
- [ ] Déclaration d'usage de l'IA dans README et rapport
- [ ] Script de démo prêt et répété

## Phases

- [ ] Phase 1 — pile + topics + producteur + Bronze (MERGE) + Cassandra + test arrêt/redémarrage
- [ ] Phase 2 — règles obligatoires + topic `alertes` + table Iceberg alertes + latence
- [ ] Phase 3 — DAG Airflow + contrôle qualité + Gold + rafraîchissement Gold + bootstrap
- [ ] Phase 4 — évaluation précision/rappel + analyse critique
- [ ] Phase 5 — bonus
- [ ] Phase 6 — README, schémas, rapport, script de démo
- [ ] Phase 7 — vérification finale depuis un état propre

## Journal

- 2026-12-11 : inventaire, choix de pile.
