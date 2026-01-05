#!/bin/sh
set -e

echo '=========================================='
echo 'Initialisation des topics Kafka'
echo '=========================================='

# Attendre que Kafka soit vraiment prêt
echo 'Attente de Kafka...'
sleep 15

# Vérifier si le topic existe
echo 'Vérification du topic taxi.raw...'
TOPIC_EXISTS=$(/opt/kafka/bin/kafka-topics.sh --list --bootstrap-server kafka-1:9092 2>/dev/null | grep -c "^taxi.raw$" || true)

if [ "$TOPIC_EXISTS" -eq 1 ]; then
  echo "✓ Topic taxi.raw existe déjà"
  /opt/kafka/bin/kafka-topics.sh --describe --topic taxi.raw --bootstrap-server kafka-1:9092
else
  echo 'Création du topic taxi.raw avec 6 partitions...'
  /opt/kafka/bin/kafka-topics.sh \
    --create \
    --bootstrap-server kafka-1:9092 \
    --topic taxi.raw \
    --partitions 6 \
    --replication-factor 3 \
    --config retention.ms=2592000000 \
    --config compression.type=snappy
  
  echo '✓ Topic créé avec succès'
  /opt/kafka/bin/kafka-topics.sh --describe --topic taxi.raw --bootstrap-server kafka-1:9092
fi

echo ''
echo 'Topics disponibles:'
/opt/kafka/bin/kafka-topics.sh --list --bootstrap-server kafka-1:9092
echo ''
echo 'Initialisation terminée !'
