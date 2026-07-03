import json
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

import click
import psycopg2
from confluent_kafka import Producer

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from shared.config import (
    POSTGRES_DB,
    POSTGRES_HOST,
    POSTGRES_PASSWORD,
    POSTGRES_PORT,
    POSTGRES_USER,
    TOPIC_CLIENT_RECOMMENDATIONS,
    TOPIC_CLIENT_SEARCH,
    kafka_config,
)


def get_db_connection():
    """Открывает соединение с PostgreSQL."""
    return psycopg2.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        dbname=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
    )


def init_db():
    """Создаёт таблицу products, если её ещё нет."""
    conn = get_db_connection()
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
            CREATE INDEX IF NOT EXISTS idx_products_name ON products USING gin (to_tsvector('russian', name));
            CREATE INDEX IF NOT EXISTS idx_products_category ON products (category);
        """)
    conn.commit()
    conn.close()


def send_to_kafka(topic: str, event: dict, use_tls: bool = False):
    """Публикует событие CLIENT API в указанный топик Kafka."""
    producer = Producer({**kafka_config(use_tls), "acks": "all"})
    producer.produce(
        topic,
        key=event.get("request_id", str(uuid.uuid4())).encode("utf-8"),
        value=json.dumps(event, ensure_ascii=False).encode("utf-8"),
    )
    producer.flush()


def search_product(name: str, use_tls: bool = False):
    """Ищет товар по имени в PostgreSQL и отправляет запрос в Kafka."""
    event = {
        "request_id": str(uuid.uuid4()),
        "type": "search",
        "query": name,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }
    send_to_kafka(TOPIC_CLIENT_SEARCH, event, use_tls)

    conn = get_db_connection()
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT product_id, name, category, brand, price_amount, price_currency
            FROM products
            WHERE name ILIKE %s OR to_tsvector('russian', name) @@ plainto_tsquery('russian', %s)
            LIMIT 10
            """,
            (f"%{name}%", name),
        )
        rows = cur.fetchall()
    conn.close()

    if not rows:
        click.echo(f"Товары по запросу '{name}' не найдены.")
        return

    click.echo(f"Результаты поиска по '{name}':")
    for row in rows:
        pid, pname, cat, brand, price, currency = row
        click.echo(f"  [{pid}] {pname} | {cat} | {brand} | {price} {currency}")


def get_recommendations(user_id: str, use_tls: bool = False):
    """Запрашивает рекомендации: событие в Kafka, выборка из PostgreSQL."""
    event = {
        "request_id": str(uuid.uuid4()),
        "type": "recommendations",
        "user_id": user_id,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }
    send_to_kafka(TOPIC_CLIENT_RECOMMENDATIONS, event, use_tls)

    conn = get_db_connection()
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT product_id, name, category, price_amount, price_currency
            FROM products
            ORDER BY RANDOM()
            LIMIT 5
            """
        )
        rows = cur.fetchall()
    conn.close()

    click.echo(f"Персонализированные рекомендации для пользователя {user_id}:")
    for i, row in enumerate(rows, 1):
        pid, pname, cat, price, currency = row
        click.echo(f"  {i}. [{pid}] {pname} ({cat}) - {price} {currency}")


@click.group()
@click.option("--tls", is_flag=True, help="Использовать TLS для Kafka")
@click.pass_context
def cli(ctx, tls):
    ctx.ensure_object(dict)
    ctx.obj["tls"] = tls
    init_db()


@cli.command("search")
@click.argument("name")
@click.pass_context
def cmd_search(ctx, name):
    """Поиск товара по имени."""
    search_product(name, ctx.obj["tls"])


@cli.command("recommend")
@click.argument("user_id")
@click.pass_context
def cmd_recommend(ctx, user_id):
    """Получить персонализированные рекомендации."""
    get_recommendations(user_id, ctx.obj["tls"])


if __name__ == "__main__":
    cli()
