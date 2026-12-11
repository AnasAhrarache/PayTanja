# Explications et questions probables du jury

Réponses courtes, à savoir expliquer sans notes. Les chiffres viennent de `docs/resultats/` et du § 5 du README.

## Kafka

**Pourquoi la clé `carte_id` ?**
Kafka garantit l'ordre uniquement à l'intérieur d'une partition. En prenant `carte_id` comme clé, toutes les transactions d'une carte arrivent dans la même partition, dans l'ordre d'envoi. Les règles par carte (rafale, voyage) voient donc une séquence ordonnée, et l'état Spark se partitionne de la même manière.

**Pourquoi 6 partitions ?**
Une partition est l'unité de parallélisme : on peut avoir au plus 6 consommateurs actifs dans un groupe. 25 tx/s ne demandent même pas une partition, mais 6 laissent de la marge pour monter en charge sans changer la clé. Augmenter le nombre de partitions plus tard casserait l'association carte → partition. Avec 500 cartes, on obtient environ 83 cartes par partition.

**Que garantissent `acks=all`, RF 3 et `min.insync.replicas=2` ?**
Un envoi n'est acquitté qu'une fois écrit sur au moins 2 répliques synchronisées. Si un broker tombe, il en reste 2 : pas de perte et les écritures continuent. Si deux brokers tombent, le producteur reçoit une erreur `NotEnoughReplicas` au lieu de perdre des données en silence. Nous avons choisi la cohérence plutôt que la disponibilité.

**Et `enable.idempotence=true` ?**
Le producteur numérote ses messages (producer id + numéro de séquence par partition). Un réessai après un timeout n'écrit donc pas de doublon dans le log.

**Pourquoi KRaft ?**
C'est le mode du cours (Kafka 4.x, sans ZooKeeper). Chaque nœud est à la fois broker et contrôleur, ce qui économise de la RAM. En production, on séparerait les contrôleurs.

## Spark Structured Streaming

**Event time ou processing time ?**
Event time : la colonne `ts` du paiement. Un paiement en retard est compté dans la bonne minute, et un rejeu après panne produit les mêmes alertes.

**À quoi sert le watermark de 1 minute ?**
Il dit à Spark jusqu'où attendre les retardataires. Au-delà, l'état peut être purgé : sinon il grossirait sans limite. Une transaction qui arrive plus d'une minute après le watermark est ignorée par l'opérateur à état ; c'est une limite assumée.

**Pourquoi pas `groupBy(window(...)).count()` pour la rafale ?**
Deux raisons :
1. En mode `append`, une fenêtre n'est émise qu'une fois le watermark passé au-delà de sa fin, soit au moins 1 min plus 1 min de watermark. L'objectif de 5 s est alors impossible. En mode `update`, on réémettrait le compte à chaque micro-batch, avec des doublons.
2. Une agrégation renvoie `(carte, fenêtre, compte)`, sans `tx_id`. Or l'énoncé impose le `tx_id` dans l'alerte.

Nous utilisons donc `applyInPandasWithState` : un état par carte, qui contient les transactions des 30 dernières minutes. L'alerte porte le `tx_id` de la 6e transaction de la minute.

**Fenêtre tumbling ou sliding ?**
Aucune des deux. Nous utilisons une fenêtre **ancrée sur chaque transaction** : `(t − 60 s, t]`.
- Avec une fenêtre tumbling, 3 tx à 12:00:50 puis 3 tx à 12:01:10 donnent 6 tx en 20 s, mais seulement 3 par fenêtre : la fraude est ratée.
- Avec une fenêtre sliding à pas de 10 s, la même rafale apparaît dans 6 fenêtres et produit 6 alertes.

La fenêtre ancrée détecte la rafale dès la transaction qui fait dépasser le seuil. Ensuite, on ne réalerte pas tant que la fenêtre reste au-dessus de 5 : une seule alerte par épisode.

**Comment marche la règle « montant anormal » ?**
Par une jointure flux–table statique avec `lake.gold.moyenne_carte`. Une table statique n'est normalement lue qu'une fois. Ici, chaque minute, nous vérifions l'identifiant du snapshot Iceberg de la table Gold ; s'il a changé, nous la relisons. Le batch nocturne est donc pris en compte sans redémarrage.

**Que se passe-t-il au démarrage à froid ?**
Sans historique, Gold est vide et une carte inconnue ne déclenche jamais « montant anormal » (jointure interne). `run.ps1 up` lance donc un bootstrap : 3 jours d'historique sans fraude, puis Silver → contrôle → Gold. La règle fonctionne dès la première minute.

**Que se passe-t-il si les fraudes polluent la moyenne ?**
Une fraude à 30 fois la moyenne, comptée dans la moyenne, la gonfle et masque les fraudes suivantes. Gold exclut donc les transactions qui ont déclenché une alerte « montant anormal ». Nous ne pouvons pas utiliser `fraude_injectee` : c'est la vérité terrain, réservée à l'évaluation. Limite : une fraude non détectée reste comptée. Une médiane serait plus robuste.

**Comment mesurez-vous la latence ?**
CreateTime Kafka de l'alerte moins CreateTime Kafka de la transaction, jointes sur `tx_id`. Cela couvre ingestion, détection et publication, sur la même horloge (celle de la VM Docker). Nous publions p50, p95 et p99.

**Pourquoi la latence est-elle d'environ 2 à 3 s et pas 100 ms ?**
Spark fonctionne en micro-batchs. Chaque batch lit Kafka, met à jour l'état (checkpoint), collecte les alertes, publie, puis valide le checkpoint. En moyenne, une transaction attend la moitié d'un batch, puis le batch suivant entier. Pour descendre sous la seconde, il faudrait Flink (que nous avons mesuré en bonus) ou le Real-Time Mode de Spark 4.3, que nous n'utilisons pas car le cours impose Spark 4.1.

**Que s'est-il passé avec l'horloge ?**
L'horloge de la VM Docker (WSL2) faisait des sauts de +13 s pendant 40 à 100 ms. Cause : l'horloge Windows avait 13 s d'avance et le service `w32time` était arrêté. Effets : des latences négatives et des triggers bloqués. Correctifs :
- `commun/horloge.py` filtre ces pics : il n'adopte un saut que s'il persiste au moins 3 s ;
- les horodatages Kafka sont fixés explicitement ;
- le trigger est à 0 s.

Correctif système : `w32tm /resync`.

## Exactement une fois et idempotence

**Que se passe-t-il si on tue le job Spark ?**
Spark relit son checkpoint (offsets plus état) et rejoue le dernier micro-batch non validé : c'est « au moins une fois ». Bronze fait `MERGE ON tx_id` et les lignes déjà présentes ne sont pas réinsérées : « exactement une fois en effet ». Mesure de la vérification finale : 140 686 lignes Bronze = 129 600 (historique) + 11 086 messages Kafka, 0 doublon, 0 manquante.

**Et les alertes ?**
Le topic `alertes` est en « au moins une fois » : lors d'un premier essai, 10 080 messages pour 6 107 alertes distinctes (à la vérification finale, aucun rejeu : 778/778). La table Iceberg des alertes fait `MERGE ON tx_id, regle` et contient 0 doublon. Un consommateur du topic doit dédupliquer sur `(tx_id, regle)`. Pour faire mieux, il faudrait des transactions Kafka (producteur transactionnel et `read_committed`), que Spark ne propose pas nativement.

**Pourquoi le DAG est-il idempotent ?**
- Silver et Gold KPI remplacent la partition du jour (`overwritePartitions`).
- `moyenne_carte` est recalculée entièrement (`createOrReplace`).
- Les sommes et moyennes sont calculées en `decimal(18,2)`. En `double`, l'ordre d'addition dépend du parallélisme, et deux exécutions donnaient des résultats différents au dernier bit près (empreintes différentes).

Le test vérifie que l'empreinte SHA-256 des tables est identique après deux exécutions.

**Que se passe-t-il si le contrôle qualité échoue ?**
La tâche sort avec le code 1 et n'a pas de réessai. `silver_vers_gold` passe en `upstream_failed` : Gold garde le même snapshot. Silver, en revanche, contient les données invalides du jour : c'est voulu, cela permet de diagnostiquer. Après correction, on relance le DAG.

## Cassandra

**Pourquoi cette clé primaire ?**
On modélise à partir de la requête : « les 20 dernières transactions d'une carte ». La partition `carte_id` donne une seule partition à lire. Le clustering `ts DESC` stocke les lignes déjà triées, et `LIMIT 20` lit les 20 premières. `tx_id` départage deux paiements à la même milliseconde.

**Pourquoi un TTL de 7 jours ?**
La table sert uniquement la consultation récente ; l'historique est dans Iceberg. Le TTL borne la taille des partitions. Avec TWCS par jour, des SSTables entières expirent d'un coup, sans compaction des tombstones.

**Quel RF et quelle consistance en production ?**
RF 3 par DC, écriture et lecture en `LOCAL_QUORUM` (2 sur 3). Comme W + R = 4 > 3, une lecture voit toujours la dernière écriture acquittée, on tolère un nœud en panne et on évite la latence inter-DC.

## Iceberg et Airflow

**Pourquoi Bronze, Silver et Gold ?**
- Bronze est brut, rejouable, sans transformation.
- Silver est dédoublonné, typé et enrichi des alertes.
- Gold contient les agrégats métier.

Chaque couche se recalcule à partir de la précédente.

**Pourquoi un catalogue `hadoop` ?**
C'est celui du cours, sans service supplémentaire. Sa limite : les commits concurrents reposent sur un renommage atomique de fichier. Nous l'avons observé avec un `DELETE` en conflit avec le streaming, résolu par un prédicat ciblé et des réessais. En production, nous utiliserions un catalogue REST.

## Évaluation

**Pourquoi la rafale a-t-elle autant de faux positifs ?**
25 tx/s réparties sur 500 cartes donnent environ 3 tx par minute et par carte. Avec un trafic de Poisson, dépasser 5 tx en une minute arrive très souvent par hasard. La règle « > 5 en 1 min » est réaliste pour une vraie carte (quelques transactions par jour), mais pas pour un générateur aussi dense. Le tableau de sensibilité montre le compromis : un seuil à 10 améliore beaucoup la précision et perd du rappel. Nous gardons le seuil de l'énoncé et le documentons.

**Précision stricte ou large ?**
- Stricte : l'alerte tombe sur une fraude du même type que la règle.
- Large : l'alerte tombe sur n'importe quelle fraude.

Une rafale détectée par la règle « montant » reste un vrai positif pour la banque.

**Rappel par transaction ou par épisode ?**
Une rafale de 8 transactions ne déclenche qu'une alerte, sur la 6e. Le rappel par transaction est donc au maximum de 1 sur 8 (12,5 %). Le rappel par épisode (au moins une alerte par scénario) est le plus pertinent pour la banque.
