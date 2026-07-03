#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

if ! docker compose ps --status running spark-master 2>/dev/null | grep -q spark-master; then
  echo "Сервис spark-master не запущен."
  echo "Запустите: docker compose up -d spark-master spark-worker namenode datanode"
  exit 1
fi

docker compose exec -T spark-master \
  /spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0 \
  /opt/analytics/spark_analytics.py
