import json
import os
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = PROJECT_ROOT / "data"
CERTS_DIR = PROJECT_ROOT / "certs"

KAFKA_PRIMARY = os.getenv("KAFKA_PRIMARY_BOOTSTRAP", "localhost:9092,localhost:9093,localhost:9094")
KAFKA_SECONDARY = os.getenv("KAFKA_SECONDARY_BOOTSTRAP", "localhost:9192,localhost:9193,localhost:9194")

TOPIC_SHOP_PRODUCTS = "shop.products"
TOPIC_SHOP_PRODUCTS_FILTERED = "shop.products.filtered"
TOPIC_CLIENT_SEARCH = "client.search"
TOPIC_CLIENT_RECOMMENDATIONS = "client.recommendations.request"
TOPIC_ANALYTICS_RECOMMENDATIONS = "analytics.recommendations"

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
POSTGRES_DB = os.getenv("POSTGRES_DB", "marketplace")
POSTGRES_USER = os.getenv("POSTGRES_USER", "marketplace")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "marketplace123")

HDFS_NAMENODE = os.getenv("HDFS_NAMENODE", "hdfs://localhost:8020")
HDFS_DATA_PATH = os.getenv("HDFS_DATA_PATH", "/marketplace/products")

SSL_CA = str(CERTS_DIR / "ca-cert")
SSL_CERT = str(CERTS_DIR / "kafka-client-signed.crt")
SSL_KEY = str(CERTS_DIR / "kafka-client-key.pem")

BANNED_FILE = DATA_DIR / "banned_products.json"
PRODUCTS_FILE = DATA_DIR / "products.json"
DEBUG_OUTPUT_DIR = DATA_DIR / "debug"


def kafka_config(use_tls: bool = False) -> dict:
    """Параметры подключения confluent-kafka producer/consumer."""
    cfg = {
        "bootstrap.servers": KAFKA_PRIMARY,
        "client.id": "marketplace-client",
    }
    if use_tls and Path(SSL_CA).exists():
        cfg.update({
            "security.protocol": "SSL",
            "ssl.ca.location": SSL_CA,
            "ssl.certificate.location": SSL_CERT,
            "ssl.key.location": SSL_KEY,
        })
    return cfg


def load_banned_list() -> dict:
    """Загружает список запрещённых товаров из JSON-файла."""
    with open(BANNED_FILE, encoding="utf-8") as f:
        return json.load(f)


def save_banned_list(data: dict) -> None:
    """Сохраняет список запрещённых товаров в JSON-файл."""
    with open(BANNED_FILE, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
