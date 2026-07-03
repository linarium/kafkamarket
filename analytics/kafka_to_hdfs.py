import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Consumer, KafkaError
from hdfs import InsecureClient

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from shared.config import HDFS_DATA_PATH, KAFKA_SECONDARY, TOPIC_SHOP_PRODUCTS_FILTERED
from shared.kafka_health import kafka_unavailable_message, wait_for_kafka


def wait_for_kafka_cluster(bootstrap: str, timeout: float = 60.0) -> bool:
    """Ждёт доступности secondary-кластера Kafka."""
    return wait_for_kafka(bootstrap, timeout=timeout)


def run():
    """Читает реплику топика из secondary-кластера и пишет батчи в HDFS."""
    hdfs_url = sys.argv[1] if len(sys.argv) > 1 and not sys.argv[1].startswith("-") else "http://localhost:9870"
    once = "--once" in sys.argv
    topic = f"primary.{TOPIC_SHOP_PRODUCTS_FILTERED}"

    if not wait_for_kafka_cluster(KAFKA_SECONDARY):
        print(kafka_unavailable_message(KAFKA_SECONDARY, "HDFS-LOADER"))
        sys.exit(1)

    client = InsecureClient(hdfs_url, user="hdfs")
    hdfs_dir = HDFS_DATA_PATH
    try:
        client.makedirs(hdfs_dir)
    except Exception:
        pass

    consumer = Consumer({
        "bootstrap.servers": KAFKA_SECONDARY,
        "group.id": "hdfs-loader",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": True,
    })
    consumer.subscribe([topic])
    print(f"[HDFS-LOADER] Читаю '{topic}' из вторичного кластера -> HDFS {hdfs_dir}")

    batch = []
    total = 0
    idle_seconds = 0
    idle_limit = 5 if once else None

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                if batch:
                    total += _flush(client, hdfs_dir, batch)
                    batch = []
                if once:
                    idle_seconds += 1
                    if idle_limit and idle_seconds >= idle_limit:
                        break
                continue

            idle_seconds = 0
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    print(f"Ошибка: {msg.error()}")
                continue

            product = json.loads(msg.value().decode("utf-8"))
            batch.append(product)
            if len(batch) >= 10:
                total += _flush(client, hdfs_dir, batch)
                batch = []
                if once:
                    break
    except KeyboardInterrupt:
        pass
    finally:
        if batch:
            total += _flush(client, hdfs_dir, batch)
        consumer.close()

    if total == 0:
        print(
            "[HDFS-LOADER] Сообщений нет. Сначала выполните:\n"
            "  1. cd stream-processor && faust -A filter_service worker -l info\n"
            "  2. python shop-api/producer.py\n"
            "  3. подождите ~15 с (MirrorMaker)\n"
            "  4. повторите эту команду"
        )
        sys.exit(1)

    print(f"[HDFS-LOADER] Готово, записано записей: {total}")


def _flush(client, hdfs_dir, batch) -> int:
    """Записывает пакет товаров в JSON-файл на HDFS."""
    ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    path = f"{hdfs_dir}/products_{ts}.json"
    data = json.dumps(batch, ensure_ascii=False, indent=2)
    client.write(path, data=data, overwrite=True)
    print(f"[HDFS-LOADER] Записано {len(batch)} записей -> {path}")
    return len(batch)


if __name__ == "__main__":
    run()
