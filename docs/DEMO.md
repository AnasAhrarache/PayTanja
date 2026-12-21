# Script de démonstration (environ 12 minutes)

## Avant la séance

- Démarrer Docker Desktop (au moins 8 Go alloués à WSL2 : Airflow tourne en même temps que le streaming).
- Vérifier l'horloge Windows : `w32tm /stripchart /computer:time.windows.com /samples:3 /dataonly`. Si l'écart dépasse 1 s, dans PowerShell en administrateur : `Start-Service w32time; w32tm /resync`.
- Dix minutes avant, lancer :

```powershell
.\run.ps1 demo
```

La commande démarre ce qui manque (installation complète si c'est la première fois), ouvre le tableau de bord et affiche les étapes. Elle ne demande pas Internet une fois les images construites : la carte du Maroc est dessinée à partir d'un fichier local.

- Vérifier que les quatre pastilles de l'en-tête sont vertes : Kafka, Détection, Cassandra, Dernière alerte.

## 1. Architecture (1 min)

Montrer `docs/architecture.png` et suivre une transaction : générateur → Kafka (6 partitions, RF 3) → Spark → topic `alertes`, Bronze (Iceberg) et Cassandra → Airflow (Silver, contrôle qualité, Gold) → Gold revient dans Spark comme référence des règles « montant anormal » et « rafale adaptative ».

## 2. Injecter des fraudes (3 min) — page Temps réel

1. Cliquer sur **Montant anormal**. Le suivi affiche « Détectée en … s », et la ligne apparaît sur fond violet dans le fil d'alertes.
2. Cliquer sur **Voyage impossible** : un arc apparaît sur la carte. Le deuxième paiement part 5 à 12 s après le premier.
3. Cliquer sur **Rafale** : l'envoi dure une quinzaine de secondes, l'alerte part au sixième paiement.

À dire : la transaction passe par Kafka et Spark comme les autres. La latence affichée va de l'écriture de la transaction dans Kafka à l'écriture de l'alerte dans Kafka. Montrer l'histogramme et sa ligne à 5 s.

Si le suivi affiche « Pas de nouvelle alerte », la carte avait déjà un épisode en cours : c'est la déduplication (une alerte par épisode). Recommencer.

## 3. Enquêter sur une carte (1 min) — page Enquête carte

Cliquer sur la carte d'une alerte. Montrer les 20 dernières transactions (Cassandra, clé `((carte_id), ts DESC, tx_id)`), les montants comparés au seuil de 10 fois la moyenne, le trajet et les alertes passées. Saisir aussi `C0042` : l'identifiant est pseudonymisé à la volée.

## 4. Panne du job Spark (4 min, en continuant à parler)

```powershell
.\run.ps1 redemarrage
```

Le script tue le job avec `docker kill`, attend 30 s et le relance. Pendant ce temps, sur le tableau de bord : la pastille « Détection » passe au rouge, puis redevient verte et le retard se résorbe (page Système). Résultat attendu dans le terminal : 0 doublon, 0 transaction manquante. Secours : `docs/resultats/redemarrage.json`.

## 5. Batch Airflow et Gold (2 min) — page Indicateurs

```powershell
.\run.ps1 dag
```

La page Indicateurs montre l'état de chaque tâche, le résultat du contrôle qualité et les indicateurs du jour. Expliquer que le contrôle est bloquant : s'il échoue, Gold n'est pas publié (`docs/resultats/test_dag_<date>.txt`). Moins d'une minute après la fin, le job de streaming recharge les moyennes et les seuils de rafale : `docker logs --tail 50 spark-streaming | Select-String Gold`.

## 6. Qualité de détection (1 min) — page Qualité de détection

Montrer la précision très basse de la règle rafale de l'énoncé, expliquer pourquoi (3 transactions par minute et par carte en trafic normal), puis la variante adaptative et la courbe selon le score minimal. Dire que les bons résultats de « montant anormal » et « voyage impossible » viennent de fraudes simulées faciles à séparer.

## Plan B

Si Docker plante : captures de `docs/captures/` et sorties brutes de `docs/resultats/`. Sans tableau de bord, les mêmes étapes existent en ligne de commande : `.\run.ps1 fraudes rafale C0042`, `.\run.ps1 alertes`, `.\run.ps1 cassandra C0042`.
