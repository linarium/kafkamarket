#!/usr/bin/env bash
set -euo pipefail

PRIMARY="${KAFKA_PRIMARY_BOOTSTRAP:-kafka-primary-1:29092}"
SECONDARY="${KAFKA_SECONDARY_BOOTSTRAP:-kafka-secondary-1:29192}"

echo "=== Ожидание primary-кластера Kafka ==="
until kafka-topics --bootstrap-server "$PRIMARY" --list &>/dev/null; do
  sleep 2
done

echo "=== Создание топиков на primary-кластере ==="
TOPICS=(
  "shop.products:3:3"
  "shop.products.filtered:3:3"
  "client.search:3:3"
  "client.recommendations.request:3:3"
  "analytics.recommendations:3:3"
)

for spec in "${TOPICS[@]}"; do
  IFS=':' read -r topic partitions rf <<< "$spec"
  kafka-topics --bootstrap-server "$PRIMARY" \
    --create --if-not-exists \
    --topic "$topic" \
    --partitions "$partitions" \
    --replication-factor "$rf" \
    --config min.insync.replicas=2 \
    --config retention.ms=604800000
  echo "Создан топик: $topic (partitions=$partitions, rf=$rf, min.insync.replicas=2)"
done

echo "=== Ожидание secondary-кластера Kafka ==="
until kafka-topics --bootstrap-server "$SECONDARY" --list &>/dev/null; do
  sleep 2
done

echo "=== Создание топиков на secondary-кластере ==="
for spec in "${TOPICS[@]}"; do
  IFS=':' read -r topic partitions rf <<< "$spec"
  kafka-topics --bootstrap-server "$SECONDARY" \
    --create --if-not-exists \
    --topic "$topic" \
    --partitions "$partitions" \
    --replication-factor "$rf" \
    --config min.insync.replicas=2
  echo "Создан топик на secondary: $topic"
done

echo "=== Топики успешно созданы ==="
