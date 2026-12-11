#!/bin/bash
# Création idempotente des topics PayTanja (relançable sans erreur).
set -euo pipefail
K="/opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:19092"

# transactions : 6 partitions (parallélisme max. de 6 consommateurs, cf. chap. 5),
# réplication 3 + min.insync.replicas=2 (tolère la panne d'un broker sans perte).
$K --create --if-not-exists --topic transactions --partitions 6 --replication-factor 3 \
   --config min.insync.replicas=2
# alertes : clé carte_id, même garanties de durabilité
$K --create --if-not-exists --topic alertes --partitions 3 --replication-factor 3 \
   --config min.insync.replicas=2
# alertes produites par le job Flink SQL (bonus, comparaison de latence)
$K --create --if-not-exists --topic alertes_flink --partitions 3 --replication-factor 3 \
   --config min.insync.replicas=2

$K --describe --topic transactions
$K --describe --topic alertes
echo "Topics prêts."
