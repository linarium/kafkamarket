#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

echo "=== Настройка Kafka Marketplace ==="

JMX_JAR="$ROOT/config/jmx-exporter/jmx_prometheus_javaagent.jar"
if [ ! -f "$JMX_JAR" ]; then
  echo "Скачиваю JMX Prometheus Java Agent..."
  curl -fsSL -o "$JMX_JAR" \
    "https://repo1.maven.org/maven2/io/prometheus/jmx/jmx_prometheus_javaagent/0.20.0/jmx_prometheus_javaagent-0.20.0.jar"
fi

if [ ! -f "$ROOT/certs/ca-cert" ]; then
  echo "Генерирую TLS-сертификаты..."
  bash "$ROOT/scripts/generate-certs.sh"
fi

for f in keystore key truststore; do
  echo "changeit" > "$ROOT/certs/${f}.creds"
done

mkdir -p "$ROOT/data/debug"

if [ ! -d "$ROOT/.venv" ]; then
  echo "Создаю виртуальное окружение Python..."
  python3 -m venv "$ROOT/.venv"
fi
source "$ROOT/.venv/bin/activate"
pip install -q -r "$ROOT/requirements.txt"

echo ""
echo "=== Настройка завершена ==="
echo "Запуск: docker compose up -d"
echo "Далее следуйте инструкциям в README.md."
