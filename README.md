# PayTanja — détection de fraude en temps réel

Mini-projet du module **Big Data & Clusters Distribués** (Pr. H. Zili), Master SITBD — FSTT, Université Abdelmalek Essaâdi, Tanger.
Binôme : **Anas Ahrarache** et **Mohamed Ait Ezzaouite**.

PayTanja (application de paiement fictive du cours) détecte les paiements suspects au moment où ils se produisent, conserve un historique fiable pour l'audit et produit chaque jour des indicateurs pour le service des risques. Toutes les données sont générées.

| Ce qui est livré | Où |
|---|---|
| Générateur ≥ 20 tx/s (500 cartes, 6 villes, 100 commerçants) + injection de 4 types de fraude | `generateur/` |
| Kafka 3 brokers : `transactions` (6 partitions, RF 3, clé `carte_id`), `alertes` (RF 3) | `docker-compose.yml`, `docker/kafka/` |
| Spark Structured Streaming : 4 règles (2 obligatoires + 2 bonus) en event time + watermark | `streaming/` |
| Cassandra : 20 dernières transactions d'une carte + CLI | `cassandra/` |
| Iceberg Bronze (transactions + alertes) sans doublon après redémarrage (MERGE) | `streaming/app.py`, `scripts/` |
| DAG Airflow Bronze → Silver → contrôle qualité bloquant → Gold, idempotent | `airflow/dags/`, `batch/` |
| Précision / rappel par règle, matrices de confusion, latence | `evaluation/`, `docs/resultats/` |
| Bonus : voyage impossible, commerçant à risque, tableau de bord Streamlit, pseudonymisation + note loi 09-08, Flink SQL, MLlib | voir § Bonus |
| Rapport LaTeX (PDF) | `rapport/` |
| Script de démonstration, explications pour la soutenance | `docs/DEMO.md`, `docs/EXPLICATIONS.md` |

---

## 1. Installation en une commande

Prérequis : Docker Desktop (WSL2 sous Windows) avec ≥ 8 Go alloués, ~10 Go de disque. Rien d'autre (Spark, Airflow, Python tournent dans des conteneurs).

```powershell
.\run.ps1 up          # Windows PowerShell
```
```bash
./run.sh up           # Linux / macOS / Git Bash
```

`up` : crée `.env` (clé de pseudonymisation aléatoire, jamais commitée), construit les images, démarre les 3 brokers Kafka + `cassandra-1`, crée les topics et le schéma CQL, **génère l'historique de démarrage et exécute le batch une fois** (Gold non vide → la règle « montant anormal » fonctionne dès la première minute), puis démarre le job de streaming, le générateur et le tableau de bord.

| Interface | URL |
|---|---|
| Tableau de bord des alertes (Streamlit) | http://localhost:8501 |
| Spark UI (job de streaming) | http://localhost:4040 |
| Airflow (après `run.ps1 batch`) | http://localhost:8080 |
| Flink (après `run.ps1 flink`) | http://localhost:8081 |

Autres commandes (`.\run.ps1 help`) : `fraudes [type] [carte]`, `alertes` (consommateur console), `cassandra C0042`, `latence`, `batch`, `dag AAAA-MM-JJ`, `test-dag`, `evaluer`, `mllib`, `redemarrage`, `doublons`, `tests`, `flink`, `stats`, `stop-streaming`, `down`, `nettoyer` (supprime aussi les volumes et checkpoints).

Les commandes du cours restent valables : `docker compose --profile kafka up -d`, `docker compose --profile cassandra up -d cassandra-1`.

## 2. Architecture

![Architecture](docs/architecture.png)

Source Mermaid : [`docs/architecture.mmd`](docs/architecture.mmd).

```mermaid
flowchart LR
    G["Générateur (25 tx/s)"] -->|"clé carte_id"| K[("Kafka transactions<br/>6 part., RF 3")]
    K --> S1["Spark : detection<br/>état par carte"]
    REF[("Gold moyenne_carte")] -.->|relue si nouveau snapshot| S1
    S1 --> KA[("Kafka alertes")]
    K --> S2["Spark : bronze"] --> B[("Iceberg Bronze")]
    S2 --> C[("Cassandra<br/>20 dernières")]
    KA --> S3["Spark : alertes_iceberg"] --> BA[("Iceberg alertes")]
    KA --> D["Streamlit"]
    B --> A["Airflow"] --> SV[("Silver")] --> Q{"Qualité"} -->|OK| GD[("Gold")]
    GD -.-> REF
```

Un seul *driver* Spark exécute trois requêtes indépendantes (chacune avec son checkpoint) :

| Requête | Déclencheur | Rôle |
|---|---|---|
| `detection` | 0 s (micro-batchs enchaînés) | règles → topic `alertes` |
| `bronze` | 15 s | `MERGE` Iceberg Bronze + upsert Cassandra |
| `alertes_iceberg` | 15 s | topic `alertes` → `MERGE` Iceberg `lake.bronze.alertes` |

Séparer la détection des écritures Iceberg (un commit coûte 1 à 3 s) évite que le stockage retarde les alertes.

### Réutilisation du cours

Le matériel du cours n'était pas présent sur le disque (seul le TP1 Hadoop l'était) ; il a été repris du site du cours et rendu compatible :
- `docker-compose` du cours (Kafka 4.4.0 en KRaft, `kafka-1..3`, ports 9092/9094/9095, `cassandra-1` en `dc_tanger`, profils `kafka`/`cassandra`) : repris tel quel, avec tas JVM réduits et limites mémoire ;
- `producteur.py` du chapitre 5 (confluent-kafka, `acks=all`, idempotence, zstd, `linger.ms=20`) : base de `generateur/producteur.py` ;
- DAG `pipeline_ventes_quotidien` et `controle_qualite.py` du chapitre 8 (Airflow 3, `airflow.sdk`, `@task.bash`, `spark-submit`, sortie en erreur) : base de `airflow/dags/paytanja_quotidien.py` et `batch/controle_qualite.py` ;
- configuration Iceberg des chapitres 4/8 (catalogue `lake`, `type=hadoop`, entrepôt `/home/etudiant/lakehouse/warehouse`, `iceberg-spark-runtime-4.1_2.13:1.12.0`) : dans `docker/spark/spark-defaults.conf`.

Versions : Spark 4.1.4 (PySpark), Iceberg 1.12.0, Kafka 4.4.0, Cassandra 5.0, Airflow 3.3.2, Flink 1.20 (bonus). Spark/Airflow tournent en conteneur (au lieu d'un PySpark installé par pip sur la machine) pour une installation reproductible sous Windows.

## 3. Données

Chaque transaction : `tx_id` (UUID), `carte_id`, `montant` (MAD), `ville`, `lat`, `lon`, `commercant_id`, `ts` (event time ISO 8601 UTC), `fraude_injectee`, `type_fraude`, `scenario_id`.

- 500 cartes, chacune avec un **profil** : ville de résidence et montant moyen habituel (loi log-normale, médiane ≈ 300 MAD). Les paiements normaux suivent une loi exponentielle autour de cette moyenne, dans la ville de la carte.
- 6 villes réelles : Tanger, Casablanca, Rabat, Fès, Marrakech, Agadir (coordonnées du centre).
- 100 commerçants `M001..M100`, dont 5 sur la liste de surveillance (`referentiel/commercants_surveilles.csv`) ; quelques clients légitimes y paient quand même (poids 0,02) → faux positifs réalistes.
- Débit 25 tx/s (paramètre `TX_PAR_SECONDE`).

Scénarios injectés (taux réglables dans `.env`) :

| Scénario | Injection | Règle |
|---|---|---|
| `montant_anormal` | 1 paiement de 15 à 40 × la moyenne de la carte | montant > 10 × moyenne Gold |
| `rafale` | 8 paiements en ~20 s sur la même carte | > 5 tx de la même carte en 1 min |
| `voyage_impossible` | 1 paiement légitime dans la ville de la carte puis, 5 s à 10 min plus tard, un paiement dans une ville à > 300 km (seul le 2e est frauduleux) | 2 villes > 300 km en < 30 min |
| `commercant_risque` | 1 paiement chez un commerçant surveillé | commerçant sur liste de surveillance |

`fraude_injectee`, `type_fraude` et `scenario_id` ne servent **qu'à l'évaluation** : le job de détection les retire explicitement avant d'appliquer les règles (`COLONNES_REGLES` dans `streaming/app.py`).

## 4. Choix techniques justifiés

### Kafka : partitions, clé, fiabilité
- **Clé `carte_id`** : toutes les transactions d'une carte vont dans la même partition, donc sont **ordonnées** ; les règles par carte (rafale, voyage) et l'état Spark sont partitionnés de la même manière.
- **6 partitions** : unité de parallélisme (jusqu'à 6 consommateurs d'un même groupe) ; largement suffisant pour 25 tx/s et extensible sans changer la clé. Avec 500 cartes, la répartition est équilibrée (~83 cartes/partition).
- **RF 3 + `min.insync.replicas=2` + producteur `acks=all`** : une écriture n'est confirmée que si 2 répliques l'ont reçue ; le cluster tolère la panne d'un broker sans perte ni arrêt des écritures (chapitre 5).
- **`enable.idempotence=true`** : le producteur numérote ses envois, Kafka ignore les doublons dus aux réessais.
- Topics créés explicitement (`kafka-init`, `auto.create.topics.enable=false`) : pas de topic créé par erreur avec 1 partition.

### Streaming : event time, watermark, fenêtres, sortie
- **Event time** : toutes les règles utilisent `ts` (heure du paiement), pas l'heure de traitement. **Watermark de 1 minute** : retard toléré d'une minute ; il sert à purger l'état (expiration en event time) et à écarter les données trop en retard.
- **Rafale et voyage impossible : opérateur à état `applyInPandasWithState`** (une instance par `carte_id`, mode **`update`**, `EventTimeTimeout`). L'état garde les transactions des 30 dernières minutes de la carte (logique pure dans `streaming/regles.py`, testée). Pourquoi pas une agrégation fenêtrée ?
  - une agrégation avec watermark en mode `append` n'émet qu'après le passage du watermark au-delà de la fin de fenêtre (≥ 1 min + watermark) → objectif des 5 s impossible ;
  - une agrégation renvoie (carte, fenêtre, compte), pas le `tx_id` : ici l'alerte porte le `tx_id` **de la transaction qui fait passer le compte à 6**.
- **Fenêtre glissante ancrée sur chaque transaction** `(t − 60 s, t]` : contrairement à une fenêtre fixe (*tumbling*), elle ne rate pas une rafale à cheval sur deux fenêtres (test `test_rafale_a_cheval_sur_une_frontiere_de_minute`) ; contrairement à une fenêtre glissante à pas fixe (*sliding*), elle ne crée pas plusieurs alertes pour la même rafale. **Déduplication** : une seule alerte par épisode (on se tait tant que la fenêtre reste au-dessus de 5) ; voyage impossible : une alerte par carte et par période de 30 min.
- **Montant anormal : jointure flux–table statique** avec `lake.gold.moyenne_carte` (recherche par `carte_id`). **Rafraîchissement quotidien** : par défaut une table statique est lue une seule fois au démarrage ; ici, dans `foreachBatch`, le job vérifie **une fois par minute l'identifiant du dernier snapshot Iceberg** de la table Gold et la relit s'il a changé (le batch nocturne publie un nouveau snapshot). Aucun redémarrage nécessaire ; coût : une lecture de métadonnées par minute. Le catalogue est configuré sans cache (`cache-enabled=false`) pour voir le nouveau snapshot.
- **Commerçant à risque** : liste de surveillance statique (CSV) chargée au démarrage.
- **Latence** : la requête de détection enchaîne les micro-batchs (trigger 0 s) ; chaque micro-batch ne lance **qu'un job Spark** (opérateur à état + collecte de ~25–50 lignes) ; les deux règles sans état sont appliquées sur le driver et les alertes publiées avec un producteur Kafka idempotent (`acks=all`). À fort débit, on garderait ces jointures en DataFrame (`broadcast`) côté exécuteurs. Ordonnanceur `FAIR` : les petits jobs de détection ne font pas la queue derrière un `MERGE`.

### Iceberg : idempotence et absence de doublons
- **Bronze** : `foreachBatch` + `MERGE INTO lake.bronze.transactions t USING lot s ON t.tx_id = s.tx_id AND t.ts = s.ts WHEN NOT MATCHED THEN INSERT *`. Après un arrêt brutal, Spark rejoue le dernier micro-batch non validé (au moins une fois) : les lignes déjà présentes ne sont pas réinsérées → **exactement une fois en effet**. Le prédicat sur `ts` (bornes du lot) permet à Iceberg d'élaguer les fichiers des autres jours (partitionnement caché `days(ts)`).
- **Alertes** : le topic `alertes` est en « au moins une fois » (un rejeu peut republier une alerte) ; la requête `alertes_iceberg` fait un `MERGE ... ON tx_id AND regle` → table d'alertes sans doublon.
- **Cassandra** : upsert naturel (même clé primaire) → rejouer un lot ne crée pas de doublon.

### Cassandra : modélisation et cohérence
Table modélisée **à partir de la requête** « les 20 dernières transactions d'une carte » :
```sql
CREATE TABLE paytanja.transactions_par_carte (
  carte_id text, ts timestamp, tx_id text, montant double, ville text, commercant_id text,
  PRIMARY KEY ((carte_id), ts, tx_id)
) WITH CLUSTERING ORDER BY (ts DESC, tx_id ASC) AND default_time_to_live = 604800 ...;
SELECT * FROM paytanja.transactions_par_carte WHERE carte_id = ? LIMIT 20;
```
- clé de partition `carte_id` : la requête ne touche qu'une partition (un seul nœud/réplica set) ;
- regroupement `(ts DESC, tx_id)` : les lignes sont stockées de la plus récente à la plus ancienne, `LIMIT 20` lit les 20 premières sans tri ; `tx_id` rend la clé unique si deux paiements ont la même milliseconde ;
- **TTL 7 jours** + compaction `TimeWindowCompactionStrategy` (fenêtres d'un jour) : la table sert la consultation récente (l'historique est dans Iceberg) ; le TTL borne la taille des partitions (≈ 24 000 lignes max. par carte au débit simulé) et TWCS supprime des SSTables entières à expiration, sans compaction coûteuse des tombstones.
- Keyspace TP : `NetworkTopologyStrategy {'dc_tanger': 1}` (un seul nœud sur 8 Go). CLI : `.\run.ps1 cassandra C0042` (`cassandra/derniers_paiements.py`).

**En production** (raisonnement du TP2) : `{'dc_tanger': 3}` (et un 2e DC, p. ex. `dc_casa: 3`, pour la reprise après sinistre), écriture **et** lecture en **`LOCAL_QUORUM`** : avec RF = 3, quorum = 2 ; W + R = 4 > RF = 3 → toute lecture voit la dernière écriture acquittée (cohérence forte dans le DC), tout en tolérant la panne d'un nœud par DC, sans payer la latence inter-DC (`EACH_QUORUM`/`QUORUM` global attendraient l'autre DC). `ONE` en lecture serait plus rapide mais pourrait renvoyer une liste sans le dernier paiement ; `ALL` rendrait l'écriture indisponible à la première panne. En TP (1 nœud), `LOCAL_ONE` (= `LOCAL_QUORUM` avec RF 1).

### Batch quotidien (Airflow)
DAG `paytanja_quotidien` (chaque nuit à 2 h pour la veille, `catchup=False`, `max_active_runs=1`) :
`bronze_vers_silver` → `controle_qualite` (retries = 0) → `silver_vers_gold`.

| Tâche | Ce qu'elle fait | Pourquoi elle est relançable |
|---|---|---|
| `bronze_vers_silver` | transactions du jour dédoublonnées, typées, + 1 booléen d'alerte par règle et la latence d'alerte | remplace la partition `jour` (`overwritePartitions`) |
| `controle_qualite` | volume > 0, pas de null, pas de doublon `tx_id`, montants > 0, villes du référentiel, coordonnées cohérentes ; `sys.exit(1)` si échec | lecture seule |
| `silver_vers_gold` | `gold.kpi_jour_ville` (par jour et ville : nb tx, montant total, nb d'alertes par règle) ; `gold.moyenne_carte` (moyenne sur 30 jours) | remplace la partition `jour` ; table des moyennes remplacée (`createOrReplace`) |

Si le contrôle échoue, `silver_vers_gold` passe en `upstream_failed` : **Gold n'est pas modifié** (prouvé par `scripts/test_dag.sh` : même empreinte, même snapshot).

**Pollution de la moyenne par les fraudes** : la moyenne par carte exclut les transactions qui ont déclenché une alerte « montant anormal » (on ne peut pas utiliser `fraude_injectee`, réservé à l'évaluation). Sinon, une fraude de 30 × la moyenne gonflerait la moyenne de la carte d'environ 10 % sur 300 transactions et masquerait la fraude suivante. Limite : une fraude non détectée reste comptée. Variante plus robuste : médiane ou moyenne tronquée.

**Démarrage à froid** : `batch/bootstrap_historique.py` génère 3 jours d'historique (0,5 tx/s, sans fraude, mêmes profils de cartes et même pseudonymisation), les écrit dans Bronze par `MERGE` (identifiants déterministes → relançable) puis exécute Silver → contrôle → Gold pour chaque jour. Une carte absente de Gold ne déclenche jamais « montant anormal » (jointure interne) : comportement documenté et testé.

## 5. Résultats mesurés

> Valeurs de la vérification finale (section 7), fichiers bruts dans `docs/resultats/`.

Vérification finale du 2026-12-11, partie d'un état vide (`run.ps1 nettoyer`, `.env` supprimé, puis `run.ps1 up`) sur un portable Windows 11 avec Docker Desktop.

| Vérification | Résultat | Preuve |
|---|---|---|
| Installation en une commande | `run.ps1 up` : **137 s** (images déjà construites), dont l'historique de 129 600 tx et le Gold des 3 jours | — |
| Débit du générateur | **25,3 tx/s**, 0 erreur, retard d'envoi max 21 ms | `docker logs generateur` |
| Topics | `transactions` 6 partitions / RF 3, `alertes` 3 / RF 3, `min.insync.replicas=2` | `docs/resultats/topics.txt` |
| Tests unitaires | **23/23** réussis | `docs/resultats/tests_pytest.txt` |
| Alertes (consommateur console) | `tx_id`, `regle`, `score`, `carte_id` pseudonymisé, `ts` | `docs/resultats/alertes_console.txt` |
| **Latence** (Kafka → Kafka, 335 alertes) | **p50 2,50 s, p95 3,61 s, p99 4,36 s, max 4,87 s ; 100 % < 5 s** | `docs/resultats/latence_spark.json` |
| Cassandra, C0042 | 20 lignes, ordre décroissant vérifié | `docs/resultats/cassandra_C0042.txt` |
| Arrêt brutal (`docker kill`) puis reprise | Bronze 140 686 = 129 600 + 11 086 messages Kafka ; **0 doublon, 0 perte** ; alertes Iceberg 778/778, 0 doublon | `docs/resultats/redemarrage.json` |
| DAG lancé 2 fois pour le même jour | empreintes SHA-256 identiques (Silver, Gold KPI, Gold moyenne) | `docs/resultats/test_dag_2026-12-10.txt` |
| Échec qualité forcé | `controle_qualite` failed → `silver_vers_gold` upstream_failed, **Gold : même snapshot** ; puis retour à l'état sain | idem |
| Mémoire (streaming en régime) | **≈ 4,9 Gio** au total : Spark 2,1 Gio, Cassandra 1,4 Gio, Kafka 3 × 0,42 Gio, tableau de bord 136 Mio | `docs/resultats/memoire.txt` |
| Tableau de bord, DAG Airflow | captures d'écran | `docs/captures/` |

### Précision et rappel par règle

`evaluation/precision_rappel.py` sur Silver du 2026-12-11 : 30 908 transactions, dont 415 frauduleuses. Fichiers : `docs/resultats/evaluation.md`, `docs/resultats/evaluation.json`.

| Règle | Alertes | VP | FP | FN | Précision stricte | Rappel (tx) | Rappel (épisodes) |
|---|---:|---:|---:|---:|---:|---:|---:|
| Montant anormal | 113 | 113 | 0 | 0 | 100,0 % | 100,0 % | 100,0 % (113/113) |
| Rafale | 1 961 | 21 | 1 940 | 195 | 1,1 % | 9,7 % | 77,8 % (21/27) |
| Voyage impossible | 32 | 32 | 0 | 0 | 100,0 % | 100,0 % | 100,0 % (32/32) |
| Commerçant à risque | 86 | 53 | 33 | 1 | 61,6 % | 98,2 % | 98,2 % (53/54) |
| **Toutes règles** | 2 183 | 219 | 1 964 | 196 | 10,0 % | 52,8 % | — |

Matrice de confusion, toutes règles confondues : VP 219, FN 196, FP 1 964, VN 28 529.

Sensibilité de la règle rafale au seuil (recalcul batch, fenêtre glissante de 60 s) :

| Seuil (> n tx/min) | Précision (tx) | Rappel (épisodes) |
|---:|---:|---:|
| 5 | 3,0 % | 100,0 % |
| 6 | 5,4 % | 100,0 % |
| 8 | 18,2 % | 92,6 % |
| 10 | 33,9 % | 55,6 % |

### Analyse critique

1. Trois règles sur quatre sont quasi parfaites. Montant anormal et voyage impossible obtiennent 100 % de précision et de rappel ; commerçant à risque atteint 98 % de rappel.
2. **La rafale produit l'essentiel des faux positifs** : 1 940 sur 1 964. Pour tenir 25 tx/s avec 500 cartes, chaque carte fait environ 3 tx/min. Avec un trafic de Poisson, plus de 5 tx en une minute arrive donc souvent par hasard.
3. Le seuil de l'énoncé est réaliste pour une vraie carte (quelques paiements par jour), pas pour ce générateur. Le tableau de sensibilité montre le compromis : à plus de 8 tx/min, la précision est multipliée par 6 pour 7 points de rappel perdus.
4. **Le rappel par transaction de la rafale (9,7 %) est faible par construction.** Nous n'émettons qu'une alerte par épisode, sur la 6e transaction : un épisode de 8 tx plafonne donc à 1/8. C'est le rappel par épisode (77,8 %) qui compte pour la banque.
5. **Les 6 rafales manquées sont un effet de la déduplication**, alors que le batch au même seuil les retrouve toutes. Nous les avons examinées : chaque carte avait reçu une alerte « rafale » sur du trafic normal 20 à 80 s plus tôt. Son état était donc déjà « épisode en cours », et la vraie rafale est restée silencieuse.
6. Dans 2 de ces 6 cas, l'alerte est tombée sur une transaction légitime intercalée dans la rafale. La banque a donc été prévenue, mais l'évaluation compte un faux positif.
7. **Commerçant à risque (61,6 % de précision)** : des clients légitimes paient aussi chez les commerçants surveillés. Une liste seule ne suffit pas ; il faut la croiser avec d'autres signaux.
8. Au total : précision 10 % et rappel 53 % par transaction. Le rappel par transaction est tiré vers le bas par la rafale.
9. Le score **MLlib** (bonus) le montre : en combinant les signaux (rafale sur 20 s, rapport à la moyenne, commerçant), il atteint 38 % de précision pour 68 % de rappel au seuil 0,7. Les règles, elles, font 8 % de précision pour 65 % de rappel sur le même jeu de test.
10. Pistes : un seuil de rafale **par carte**, calculé dans Gold à partir du rythme habituel, comme la moyenne de montant ; une déduplication qui se rouvre si le rythme s'accélère.

### Bonus mesurés

- **MLlib** (`docs/resultats/mllib.md`) : apprentissage sur 21 635 tx, test sur les 30 % les plus récentes (9 273 tx, dont 88 fraudes). AUC-PR 0,54, AUC-ROC 0,96. Au seuil 0,7 : précision 38,2 %, rappel 68,2 % ; règles : 8,4 % et 64,8 %. Sur les rafales, le modèle a un rappel de 66 %, contre 6 % pour les règles. Échantillon de test petit : les chiffres varient d'une exécution à l'autre.
- **Flink SQL contre Spark**, règle rafale mesurée simultanément pendant 180 s (`docs/resultats/latence_spark_vs_flink.md`) : Flink p50 1,71 s / p95 2,24 s ; Spark p50 2,44 s / p95 3,55 s. L'analyse est dans le fichier.

## 6. Bonus

1. **Voyage impossible** et **commerçant à risque** : implémentés dans le même job (§ 4), évalués (§ 5).
2. **Tableau de bord Streamlit** (`dashboard/app.py`, http://localhost:8501) : transactions/s, alertes par règle, latence p50/p95 et nuage de latence, 50 dernières alertes filtrables.
3. **Pseudonymisation** de `carte_id` dès l'ingestion : `HMAC-SHA256(clé, carte_id)` tronqué à 64 bits (`commun/pseudo.py`), clé dans `.env` (non commitée, générée aléatoirement par `run.ps1 up`). Déterministe → les règles par carte fonctionnent ; sans la clé, impossible de remonter à la carte ni de recalculer le pseudonyme d'une carte connue (un SHA-256 simple serait cassé par dictionnaire sur 500 identifiants). Note de conformité : [`docs/conformite_loi_09-08.md`](docs/conformite_loi_09-08.md).
4. **Flink SQL** : la règle rafale réécrite avec une fenêtre `OVER ... RANGE INTERVAL '1' MINUTE PRECEDING` en event time (`flink/rafale.sql`), mesure de latence simultanée avec Spark (`.\run.ps1 flink`).
5. **Score MLlib** : forêt aléatoire sur Silver (rapport montant/moyenne, fréquence 20 s et 60 s, distance et vitesse depuis la transaction précédente, commerçant surveillé, heure, montant), découpage temporel 70/30, comparaison avec les règles (`evaluation/mllib_score.py`).

## 7. Démonstration et tests

- Script pas à pas : [`docs/DEMO.md`](docs/DEMO.md). Explications et questions probables du jury : [`docs/EXPLICATIONS.md`](docs/EXPLICATIONS.md).
- Tests unitaires (pytest, dans le conteneur Spark) : `.\run.ps1 tests` — haversine, pseudonymisation, générateur, règles à état (rafale à cheval sur une minute, désordre, rejeu, épisodes, voyage), construction des alertes, idempotence du `MERGE` Iceberg.
- Test d'arrêt brutal : `.\run.ps1 redemarrage` (`docker kill` du job pendant le traitement, reprise, comparaison Kafka/Bronze/alertes).
- Test du DAG : `.\run.ps1 test-dag 2026-12-10` (deux exécutions identiques + échec qualité forcé).

## 8. Contraintes 8 Go

Chaque conteneur a une limite mémoire ; tas JVM réduits : Kafka `-Xmx384m` (×3), Cassandra `MAX_HEAP_SIZE=768M`, driver Spark 1 Go en `local[4]`, 4 partitions de shuffle. Les services sont regroupés en profils pour ne démarrer que le nécessaire ; sur une machine de 8 Go, arrêter le streaming pendant le batch (`.\run.ps1 stop-streaming`, puis `batch`, puis `start-streaming`) ou arrêter Airflow avant Flink. Consommation mesurée : § 5.

## 9. Ce qui ne marche pas (ou pas parfaitement), et pourquoi

- **Règle rafale : beaucoup de faux positifs.** Pour tenir ≥ 20 tx/s avec seulement 500 cartes, chaque carte fait environ 3 tx/min. Avec un trafic de Poisson, dépasser 5 tx en une minute arrive très souvent par hasard. Le seuil de l'énoncé conviendrait à une vraie carte (quelques paiements par jour), pas à ce générateur. Voir l'analyse critique au § 5 et le tableau de sensibilité au seuil.
- **Topic `alertes` en « au moins une fois ».** Après un arrêt brutal, une même alerte peut être republiée (premier essai : 10 080 messages pour 6 107 alertes distinctes ; à la vérification finale, aucun rejeu d'alerte : 778/778). La table Iceberg des alertes est, elle, sans doublon (`MERGE`). Un consommateur du topic doit dédupliquer sur `(tx_id, regle)`. Le tableau de bord ne le fait pas : ses compteurs peuvent être surestimés juste après une reprise.
- **Collecte sur le driver.** Chaque micro-batch de détection (quelques dizaines de lignes) est collecté sur le driver pour appliquer les règles sans état et publier les alertes. C'est un choix pour la latence à ce débit ; à l'échelle d'une vraie banque, il faudrait garder ces jointures sur les exécuteurs (`broadcast`) et écrire dans Kafka avec le sink natif.
- **Arrêt du streaming plus long que la rétention Kafka (72 h).** Le 11 décembre, Kafka est resté injoignable plus de 60 s (mise en veille de la machine) et le job Spark s'est arrêté. Rien ne l'a relancé pendant 5 jours, alors que le générateur continuait à produire. Kafka a supprimé les messages non lus : Bronze n'a rien pour le 12 au 15 décembre. Au redémarrage, les offsets du checkpoint n'existaient plus et Spark s'arrêtait en boucle (`failOnDataLoss`). Corrections : `restart: on-failure` sur les conteneurs de streaming, et `FAIL_ON_DATA_LOSS` configurable (par défaut `false` : on reprend au plus ancien offset avec un avertissement, puisque les messages sont perdus de toute façon). En production : surveiller le retard des consommateurs (lag) et alerter bien avant la rétention.
- **Données en retard au-delà du watermark (1 min)** : ignorées par les règles à état (rafale, voyage).
- **Catalogue Iceberg `hadoop`.** Les commits concurrents (streaming + batch) peuvent entrer en conflit. Nous l'avons observé sur le `DELETE` de nettoyage du test qualité ; corrigé par un prédicat ciblé sur la partition et des réessais. En production : catalogue REST.
- **Batch et streaming sur la même machine.** Pendant les jobs Spark d'Airflow, la latence p50 des alertes monte vers 4 à 5 s (concurrence CPU). Sur 8 Go, arrêter le streaming pendant le batch ou planifier le batch la nuit (c'est le cas : 2 h).
- **Horloge de l'hôte.** Sur notre machine, l'horloge Windows avait 13 s d'avance sur NTP, avec le service `w32time` arrêté. Résultat : la VM Docker faisait des sauts d'horloge de +13 s pendant quelques dizaines de ms, d'où des latences négatives et des micro-batchs bloqués. `commun/horloge.py` filtre ces sauts et le trigger 0 s évite le blocage, mais la vraie correction est sur l'hôte (PowerShell administrateur : `Start-Service w32time; w32tm /resync`).
- **Moyenne Gold** : elle exclut les fraudes détectées, mais une fraude non détectée reste dans la moyenne. Une médiane serait plus robuste.
- **Sécurité** : ni TLS, ni authentification (Kafka, Cassandra, Airflow, Streamlit), ni rotation de la clé de pseudonymisation : voir [`docs/conformite_loi_09-08.md`](docs/conformite_loi_09-08.md).
- **Cluster Cassandra à 1 nœud** (contrainte 8 Go) : `cassandra-2`/`cassandra-3` existent dans le profil `cassandra-complet`, mais ne sont pas utilisés dans la démo.

## 10. Production : au-delà du TP

- **Latence** : Spark en micro-batch tient l'objectif des 5 s ; pour quelques centaines de millisecondes, PayTanja passerait à **Flink** (traitement événement par événement) ou au **Real-Time Mode de Spark 4.3** — non utilisé ici car la pile du cours reste en Spark 4.1 (compatibilité Iceberg 1.12).
- Cassandra RF 3 par DC en `LOCAL_QUORUM`, 2 DC ; Kafka sur des contrôleurs KRaft dédiés ; catalogue Iceberg REST (au lieu de `hadoop`) pour les commits concurrents ; maintenance Iceberg (compaction `rewrite_data_files`, `expire_snapshots`) planifiée dans Airflow ; sécurité (TLS, SASL/SCRAM, ACL Kafka, rôles Cassandra), supervision Prometheus/Grafana (lag, latence, watermark).

## 11. Déclaration d'usage d'assistants IA

Conformément à l'énoncé, nous déclarons avoir utilisé **Claude Code** (assistant de programmation d'Anthropic, modèle Claude Opus) pendant le projet, pour : récupérer et adapter le matériel du cours (docker-compose, producteur, DAG) ; générer une première version du code (générateur, job de streaming, jobs batch, scripts, tests, tableau de bord, Flink SQL, MLlib) ; diagnostiquer les problèmes rencontrés (notamment le défaut d'horloge de la VM Docker et la latence des micro-batchs) ; exécuter les tests et mesures ; rédiger une première version de la documentation et du rapport. Nous avons relu, exécuté et vérifié chaque composant, et nous sommes en mesure d'expliquer chaque choix (voir `docs/EXPLICATIONS.md`). Les résultats chiffrés proviennent d'exécutions réelles, enregistrées dans `docs/resultats/`.
