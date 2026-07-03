import json
import sys
from pathlib import Path

import psycopg2
from confluent_kafka import Consumer, KafkaError

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from shared.config import (
    POSTGRES_DB,
    POSTGRES_HOST,
    POSTGRES_PASSWORD,
    POSTGRES_PORT,
    POSTGRES_USER,
    TOPIC_SHOP_PRODUCTS_FILTERED,
    kafka_config,
)


def init_db():
    """Создаёт таблицу products для индексации."""
    conn = psycopg2.connect(
        host=POSTGRES_HOST, port=POSTGRES_PORT,
        dbname=POSTGRES_DB, user=POSTGRES_USER, password=POSTGRES_PASSWORD,
    )
    with conn.cursor() as cur:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS products (
                product_id VARCHAR(64) PRIMARY KEY,
                name VARCHAR(512) NOT NULL,
                description TEXT,
                category VARCHAR(256),
                brand VARCHAR(256),
                price_amount NUMERIC(12, 2),
                price_currency VARCHAR(8),
                store_id VARCHAR(64),
                data JSONB,
                created_at TIMESTAMPTZ DEFAULT NOW()
            );
        """)
    conn.commit()
    conn.close()


def index_product(product: dict):
    """Записывает или обновляет товар в PostgreSQL."""
    conn = psycopg2.connect(
        host=POSTGRES_HOST, port=POSTGRES_PORT,
        dbname=POSTGRES_DB, user=POSTGRES_USER, password=POSTGRES_PASSWORD,
    )
    price = product.get("price", {})
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO products (product_id, name, description, category, brand,
                                  price_amount, price_currency, store_id, data)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (product_id) DO UPDATE SET
                name = EXCLUDED.name,
                description = EXCLUDED.description,
                category = EXCLUDED.category,
                brand = EXCLUDED.brand,
                price_amount = EXCLUDED.price_amount,
                price_currency = EXCLUDED.price_currency,
                store_id = EXCLUDED.store_id,
                data = EXCLUDED.data
            """,
            (
                product["product_id"],
                product["name"],
                product.get("description"),
                product.get("category"),
                product.get("brand"),
                price.get("amount"),
                price.get("currency"),
                product.get("store_id"),
                json.dumps(product),
            ),
        )
    conn.commit()
    conn.close()
    print(f"[INDEXER] Проиндексирован: {product['product_id']} - {product['name']}")


def run():
    """Читает shop.products.filtered и индексирует товары в PostgreSQL."""
    init_db()
    consumer = Consumer({
        **kafka_config(),
        "group.id": "product-indexer",
        "auto.offset.reset": "earliest",
    })
    consumer.subscribe([TOPIC_SHOP_PRODUCTS_FILTERED])
    print(f"[INDEXER] Слушаю топик '{TOPIC_SHOP_PRODUCTS_FILTERED}'...")

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    print(f"Ошибка: {msg.error()}")
                continue
            product = json.loads(msg.value().decode("utf-8"))
            index_product(product)
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


if __name__ == "__main__":
    run()
