import socket
import time


def check_port(host: str, port: int, timeout: float = 1.0) -> bool:
    """Проверяет, открыт ли TCP-порт."""
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def parse_bootstrap(bootstrap: str) -> list[tuple[str, int]]:
    """Разбирает строку bootstrap.servers в список (host, port)."""
    brokers = []
    for part in bootstrap.split(","):
        part = part.strip()
        if not part:
            continue
        if ":" in part:
            host, port = part.rsplit(":", 1)
            brokers.append((host, int(port)))
        else:
            brokers.append((part, 9092))
    return brokers


def wait_for_kafka(bootstrap: str, timeout: float = 120.0) -> bool:
    """Ждёт, пока все брокеры из bootstrap станут доступны."""
    brokers = parse_bootstrap(bootstrap)
    deadline = time.time() + timeout
    while time.time() < deadline:
        if all(check_port(host, port) for host, port in brokers):
            return True
        time.sleep(2)
    return False


def kafka_unavailable_message(bootstrap: str, label: str = "Kafka") -> str:
    """Формирует текст ошибки с перечнем недоступных брокеров."""
    brokers = parse_bootstrap(bootstrap)
    down = [f"{host}:{port}" for host, port in brokers if not check_port(host, port)]
    lines = [
        f"[{label}] Не все брокеры доступны ({bootstrap}).",
        f"Недоступны: {', '.join(down) if down else 'неизвестно'}",
        "",
        "Запустите инфраструктуру:",
        "  docker compose up -d",
        "  bash scripts/check-services.sh",
        "",
        "Если брокеры падают (Exit 137) — увеличьте память Docker Desktop до 8+ GB",
        "и перезапустите:",
        "  docker compose up -d kafka-primary-1 kafka-primary-2 kafka-primary-3",
        "  docker compose up -d kafka-secondary-1 kafka-secondary-2 kafka-secondary-3",
    ]
    return "\n".join(lines)
