#!/usr/bin/env bash
set -euo pipefail

PRIMARY="${KAFKA_PRIMARY_BOOTSTRAP:-kafka-primary-1:29092}"

echo "=== Ожидание primary-кластера Kafka ==="
until kafka-topics --bootstrap-server "$PRIMARY" --list &>/dev/null; do
  sleep 2
done

echo "=== Настройка ACL на primary-кластере ==="

kafka-acls --bootstrap-server "$PRIMARY" \
  --add --allow-principal User:shop-producer \
  --operation Write --operation Describe \
  --topic shop.products

# Filter service: read shop.products, write shop.products.filtered
kafka-acls --bootstrap-server "$PRIMARY" \
  --add --allow-principal User:filter-service \
  --operation Read --operation Describe \
  --topic shop.products --group product-filter

kafka-acls --bootstrap-server "$PRIMARY" \
  --add --allow-principal User:filter-service \
  --operation Write --operation Describe \
  --topic shop.products.filtered

kafka-acls --bootstrap-server "$PRIMARY" \
  --add --allow-principal User:client-api \
  --operation Write --operation Describe \
  --topic client.search

kafka-acls --bootstrap-server "$PRIMARY" \
  --add --allow-principal User:client-api \
  --operation Write --operation Describe \
  --topic client.recommendations.request

kafka-acls --bootstrap-server "$PRIMARY" \
  --add --allow-principal User:analytics \
  --operation Write --operation Describe \
  --topic analytics.recommendations

kafka-acls --bootstrap-server "$PRIMARY" \
  --add --allow-principal User:kafka-connect \
  --operation Read --operation Describe \
  --topic shop.products.filtered --group connect-file-sink

echo "=== ACL настроены успешно ==="
