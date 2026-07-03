import json
import sys
import time
from pathlib import Path

from confluent_kafka import Producer

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from shared.config import (
    KAFKA_PRIMARY,
    PRODUCTS_FILE,
    TOPIC_SHOP_PRODUCTS,
    kafka_config,
)
from shared.kafka_health import kafka_unavailable_message, wait_for_kafka


def delivery_report(err, msg):
    """Callback доставки сообщения в Kafka."""
    if err:
        print(f"Ошибка доставки: {err}")
    else:
        print(f"Отправлено: {msg.key()} -> {msg.topic()} [{msg.partition()}]")


def send_products(use_tls: bool = False, delay: float = 0.5):
    """Отправляет товары из JSON-файла в топик shop.products."""
    if not wait_for_kafka(KAFKA_PRIMARY):
        print(kafka_unavailable_message(KAFKA_PRIMARY, "API магазина"))
        sys.exit(1)

    with open(PRODUCTS_FILE, encoding="utf-8") as f:
        products = json.load(f)

    producer = Producer({**kafka_config(use_tls), "acks": "all"})
    print(f"API магазина: отправка {len(products)} товаров в топик '{TOPIC_SHOP_PRODUCTS}'...")

    for product in products:
        key = product["product_id"]
        value = json.dumps(product, ensure_ascii=False)
        producer.produce(
            TOPIC_SHOP_PRODUCTS,
            key=key.encode("utf-8"),
            value=value.encode("utf-8"),
            callback=delivery_report,
        )
        producer.poll(0)
        time.sleep(delay)

    producer.flush()
    print("API магазина: все товары отправлены.")


if __name__ == "__main__":
    use_tls = "--tls" in sys.argv
    send_products(use_tls=use_tls)
