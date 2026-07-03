#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

check_port() {
  local port=$1
  if nc -z localhost "$port" 2>/dev/null; then
    printf "  доступен localhost:%s\n" "$port"
  else
    printf "  недоступен localhost:%s\n" "$port"
    return 1
  fi
}

echo "=== Docker-контейнеры Kafka / Spark / HDFS ==="
docker compose ps --format 'table {{.Service}}\t{{.Status}}' 2>/dev/null \
  | grep -E 'kafka|mirror|spark|namenode|connect|SERVICE' || echo "  docker compose не запущен"

echo ""
echo "=== Порты (primary 9092-9094, secondary 9192-9194) ==="
failed=0
for port in 9092 9093 9094 9192 9193 9194 9870 8080 8083; do
  check_port "$port" || failed=1
done

echo ""
if [[ $failed -ne 0 ]]; then
  echo "Часть сервисов недоступна"
  exit 1
fi

echo "Все ключевые порты доступны."
