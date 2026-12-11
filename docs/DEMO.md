# Script de démonstration (environ 10 minutes)

**Avant la séance**
- Docker Desktop est démarré, avec au moins 6 Go alloués à WSL2.
- L'horloge Windows est synchronisée. Dans PowerShell en administrateur : `Start-Service w32time; w32tm /resync`.
- La pile a été lancée au moins 5 minutes avant, pour avoir des alertes et de la latence à montrer :

```powershell
.\run.ps1 up
```

Ouvrir à l'avance : un terminal PowerShell à la racine du projet, http://localhost:8501 (tableau de bord) et http://localhost:8080 (Airflow, si `.\run.ps1 batch` a été lancé).

## 1. Architecture (1 min)

Montrer `docs/architecture.png` et suivre le chemin d'une transaction :
1. le générateur pseudonymise la carte et produit dans `transactions` (6 partitions, RF 3) ;
2. Spark consomme le topic ;
3. Spark écrit les alertes dans `alertes`, la transaction dans Bronze (Iceberg) et dans Cassandra ;
4. Airflow calcule chaque nuit Silver puis Gold ;
5. Gold sert de référence pour la règle « montant anormal ».

## 2. Kafka et générateur (1 min)

```powershell
docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:19092 --describe --topic transactions
docker logs --tail 5 generateur
```

À montrer : 6 partitions, des réplicas sur les 3 brokers, un ISR complet, environ 25 tx/s dans les logs du générateur.

## 3. Alertes en temps réel (2 min)

```powershell
.\run.ps1 alertes
```

Les alertes défilent. Montrer une ligne : `tx_id`, `regle`, `score`, `carte_id` pseudonymisé, `ts`. Ctrl+C pour sortir.

Injecter une fraude à la main et la voir apparaître :

```powershell
.\run.ps1 fraudes rafale C0042
.\run.ps1 fraudes montant_anormal C0042
.\run.ps1 fraudes voyage_impossible C0042
```

Le deuxième argument est la carte, en clair. Sans argument, `.\run.ps1 fraudes` injecte un épisode de chaque type.

Sur le tableau de bord, les compteurs par règle augmentent. Montrer la latence p50/p95 (sous 5 s) et le nuage de latence.

## 4. Cassandra (1 min)

```powershell
.\run.ps1 cassandra C0042
```

À montrer : 20 lignes, de la plus récente à la plus ancienne, et la vérification « ordre décroissant : True ». Expliquer la clé primaire `((carte_id), ts DESC, tx_id)` et le TTL de 7 jours.

## 5. Tolérance aux pannes (2 min)

```powershell
.\run.ps1 redemarrage
```

Le script tue le job Spark avec `docker kill` en pleine charge, le redémarre, puis compare Kafka, Bronze et les alertes. Résultat attendu : 0 doublon, 0 transaction manquante. Si le temps manque, montrer `docs/resultats/redemarrage.json` à la place.

Facultatif : `docker stop kafka-2`. Le générateur continue, car `min.insync.replicas=2` reste satisfait. Puis `docker start kafka-2`.

## 6. Batch Airflow (2 min)

Dans Airflow, montrer le DAG `paytanja_quotidien` : `bronze_vers_silver` → `controle_qualite` → `silver_vers_gold`.

Montrer ensuite `docs/resultats/test_dag_<date>.txt` :
- deux exécutions donnent une empreinte identique ;
- une erreur injectée (montant négatif, ville inconnue) fait échouer le contrôle, et Gold reste inchangé (même snapshot) ;
- après retrait de l'erreur, le DAG est de nouveau vert.

## 7. Évaluation (1 min)

Montrer `docs/resultats/evaluation.md` : la précision et le rappel par règle, avec les matrices de confusion.

Point critique à expliquer : les faux positifs de la règle rafale viennent du trafic de fond (environ 3 tx/min/carte), et le tableau de sensibilité au seuil montre le compromis précision/rappel.

## Plan B

Si une machine est trop lente ou si Docker plante : la vidéo ou les captures de `docs/captures/`, et les sorties brutes de `docs/resultats/`.
