import json
import sys
from pathlib import Path

import click
import faust

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from shared.config import (
    BANNED_FILE,
    TOPIC_SHOP_PRODUCTS,
    TOPIC_SHOP_PRODUCTS_FILTERED,
    load_banned_list,
    save_banned_list,
)

app = faust.App(
    "product-filter",
    broker="kafka://localhost:9092,kafka://localhost:9093,kafka://localhost:9094",
    value_serializer="json",
    store="memory://",
)

products_topic = app.topic(TOPIC_SHOP_PRODUCTS, value_type=dict)
filtered_topic = app.topic(TOPIC_SHOP_PRODUCTS_FILTERED, value_type=dict)


def is_banned(product: dict) -> bool:
    """Проверяет, входит ли товар в список запрещённых."""
    banned = load_banned_list()
    product_id = str(product.get("product_id", ""))
    name = product.get("name", "").lower()
    category = product.get("category", "")

    if product_id in banned.get("banned_product_ids", []):
        return True
    if category in banned.get("banned_categories", []):
        return True
    for word in banned.get("banned_names", []):
        if word.lower() in name:
            return True
    return False


@app.agent(products_topic)
async def filter_products(products):
    async for product in products:
        if is_banned(product):
            print(f"[FILTER] Заблокирован: {product.get('product_id')} - {product.get('name')}")
            continue
        print(f"[FILTER] Пропущен: {product.get('product_id')} - {product.get('name')}")
        await filtered_topic.send(
            key=str(product.get("product_id", "")),
            value=product,
        )


@click.group()
def cli():
    """Управление списком запрещённых товаров и запуск фильтра."""


@cli.command("run-worker")
def run_worker():
    """Запустить Faust worker для фильтрации."""
    app.main()


@cli.command("list")
def list_banned():
    """Показать список запрещённых товаров."""
    banned = load_banned_list()
    click.echo("Запрещённые ID товаров:")
    for pid in banned.get("banned_product_ids", []):
        click.echo(f"  - {pid}")
    click.echo("Запрещённые категории:")
    for cat in banned.get("banned_categories", []):
        click.echo(f"  - {cat}")
    click.echo("Запрещённые слова в названии:")
    for word in banned.get("banned_names", []):
        click.echo(f"  - {word}")


@cli.command("add-id")
@click.argument("product_id")
def add_id(product_id):
    """Добавить product_id в список запрещённых."""
    banned = load_banned_list()
    ids = banned.setdefault("banned_product_ids", [])
    if product_id not in ids:
        ids.append(product_id)
        save_banned_list(banned)
        click.echo(f"Добавлен запрещённый ID товара: {product_id}")
    else:
        click.echo(f"ID товара {product_id} уже в списке")


@cli.command("remove-id")
@click.argument("product_id")
def remove_id(product_id):
    """Удалить product_id из списка запрещённых."""
    banned = load_banned_list()
    ids = banned.get("banned_product_ids", [])
    if product_id in ids:
        ids.remove(product_id)
        save_banned_list(banned)
        click.echo(f"Удалён ID товара: {product_id}")
    else:
        click.echo(f"ID товара {product_id} не найден")


@cli.command("add-category")
@click.argument("category")
def add_category(category):
    """Добавить категорию в список запрещённых."""
    banned = load_banned_list()
    cats = banned.setdefault("banned_categories", [])
    if category not in cats:
        cats.append(category)
        save_banned_list(banned)
        click.echo(f"Добавлена запрещённая категория: {category}")


if __name__ == "__main__":
    cli()
