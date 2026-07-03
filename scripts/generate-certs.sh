#!/usr/bin/env bash
set -euo pipefail

CERT_DIR="$(cd "$(dirname "$0")/.." && pwd)/certs"
mkdir -p "$CERT_DIR"

generate_ca() {
  openssl genrsa -passout pass:changeit -out "$CERT_DIR/ca-key" 4096 2>/dev/null
  openssl req -new -x509 -days 3650 \
    -key "$CERT_DIR/ca-key" -passin pass:changeit \
    -out "$CERT_DIR/ca-cert" \
    -subj "/CN=Kafka-Marketplace-CA" 2>/dev/null
}

generate_keystore() {
  local name=$1
  local cn=$2
  local keystore="$CERT_DIR/${name}.keystore.jks"
  local truststore="$CERT_DIR/${name}.truststore.jks"

  keytool -genkey -keystore "$keystore" -alias "$name" -keyalg RSA -keysize 2048 \
    -validity 3650 -storepass changeit -keypass changeit \
    -dname "CN=$cn, OU=Kafka, O=Marketplace, L=Moscow, ST=Moscow, C=RU" \
    -ext "SAN=DNS:$cn,DNS:localhost,IP:127.0.0.1" 2>/dev/null

  keytool -certreq -keystore "$keystore" -alias "$name" -storepass changeit \
    -file "$CERT_DIR/${name}.csr" 2>/dev/null

  openssl x509 -req -CA "$CERT_DIR/ca-cert" -CAkey "$CERT_DIR/ca-key" \
    -in "$CERT_DIR/${name}.csr" -out "$CERT_DIR/${name}-signed.crt" \
    -days 3650 -CAcreateserial -passin pass:changeit 2>/dev/null

  keytool -import -keystore "$keystore" -alias CARoot -file "$CERT_DIR/ca-cert" \
    -storepass changeit -noprompt 2>/dev/null || true
  keytool -import -keystore "$keystore" -alias "$name" \
    -file "$CERT_DIR/${name}-signed.crt" -storepass changeit -noprompt 2>/dev/null

  cp "$keystore" "$truststore"
  keytool -import -keystore "$truststore" -alias CARoot -file "$CERT_DIR/ca-cert" \
    -storepass changeit -noprompt 2>/dev/null || true

  echo "Сгенерирован keystore для $name"
}

echo "=== Генерация TLS-сертификатов для Kafka Marketplace ==="
rm -f "$CERT_DIR"/*.jks "$CERT_DIR"/*.csr "$CERT_DIR"/*.crt "$CERT_DIR"/*.p12 "$CERT_DIR"/*.pem "$CERT_DIR"/ca-* 2>/dev/null || true
generate_ca

BROKERS=(
  "kafka-primary-1:kafka-primary-1"
  "kafka-primary-2:kafka-primary-2"
  "kafka-primary-3:kafka-primary-3"
  "kafka-secondary-1:kafka-secondary-1"
  "kafka-secondary-2:kafka-secondary-2"
  "kafka-secondary-3:kafka-secondary-3"
)

for entry in "${BROKERS[@]}"; do
  IFS=':' read -r name cn <<< "$entry"
  generate_keystore "$name" "$cn"
done

generate_keystore "kafka-client" "kafka-client"

CLIENT_KS="$CERT_DIR/kafka-client.keystore.jks"
keytool -importkeystore -srckeystore "$CLIENT_KS" -destkeystore "$CERT_DIR/kafka-client.p12" \
  -deststoretype PKCS12 -srcstorepass changeit -deststorepass changeit -noprompt 2>/dev/null
openssl pkcs12 -in "$CERT_DIR/kafka-client.p12" -out "$CERT_DIR/kafka-client-key.pem" \
  -nocerts -nodes -passin pass:changeit 2>/dev/null
openssl pkcs12 -in "$CERT_DIR/kafka-client.p12" -out "$CERT_DIR/kafka-client-signed.crt" \
  -nokeys -passin pass:changeit 2>/dev/null

echo "=== TLS-сертификаты сохранены в $CERT_DIR ==="
