# Аналитическая платформа «Покупай выгодно»

Эмуляция SHOP API и CLIENT API, два Kafka-кластера, потоковая фильтрация товаров (Faust), аналитика через HDFS + Spark, PostgreSQL и отладочный file sink через Kafka Connect.

## Логика

| Компонент                            | Назначение                                                                            |
|--------------------------------------|---------------------------------------------------------------------------------------|
| `shop-api/producer.py`               | Читает `data/products.json`, отправляет товары в `shop.products`                      |
| `stream-processor/filter_service.py` | Faust: читает `shop.products`, отсекает запрещённые, пишет в `shop.products.filtered` |
| `client-api/cli.py`                  | Поиск и рекомендации: запросы в Kafka + поиск в PostgreSQL                            |
| `services/product_indexer.py`        | Индексирует отфильтрованные товары в PostgreSQL                                       |
| `analytics/kafka_to_hdfs.py`         | Читает реплику из secondary-кластера, пишет в HDFS                                    |
| `analytics/spark_analytics.py`       | Аналитика по HDFS, рекомендации в `analytics.recommendations`                         |
| MirrorMaker 2                        | Копирует топики primary → secondary (префикс `primary.`)                              |
| Kafka Connect                        | FileStreamSink: `shop.products.filtered` → `data/debug/filtered_products.log`         |

Топики (3 партиции, RF=3, `min.insync.replicas=2`):

| Топик                            | Описание                       |
|----------------------------------|--------------------------------|
| `shop.products`                  | Товары от магазинов (SHOP API) |
| `shop.products.filtered`         | Товары после фильтрации        |
| `client.search`                  | Запросы поиска (CLIENT API)    |
| `client.recommendations.request` | Запросы рекомендаций           |
| `analytics.recommendations`      | Результат Spark-аналитики      |

Список запрещённых товаров - `data/banned_products.json`, управление через CLI (`stream-processor/filter_service.py`).

## Запуск

Первый раз:

```bash
bash scripts/setup.sh
docker compose up -d
bash scripts/check-services.sh   # все порты OK
```

В отдельных терминалах:

```bash
source .venv/bin/activate

# потоковый фильтр
cd stream-processor && faust -A filter_service worker -l info

# индексатор PostgreSQL
python services/product_indexer.py
```

## Тестирование

```bash
source .venv/bin/activate
export KAFKA_PRIMARY_BOOTSTRAP=localhost:9092,localhost:9093,localhost:9094

# SHOP API - отправка товаров
python shop-api/producer.py

# CLIENT API
python client-api/cli.py search "часы"
python client-api/cli.py recommend user_001

# аналитика (после ~15 с на репликацию MirrorMaker)
python analytics/kafka_to_hdfs.py http://localhost:9870 --once
bash scripts/run-spark.sh
```

### Ожидаемый результат фильтрации

| product_id   | Результат                                |
|--------------|------------------------------------------|
| 12345–12348  | попадают в `shop.products.filtered`      |
| 99999        | отфильтровывается (в списке запрещённых) |

Проверка file sink:

```bash
cat data/debug/filtered_products.log
```

Управление запрещёнными товарами:

```bash
python stream-processor/filter_service.py list
python stream-processor/filter_service.py add-id 12346
python stream-processor/filter_service.py remove-id 12346
```

## Kafka

| Компонент           | Порт                                                    |
|---------------------|---------------------------------------------------------|
| Primary cluster     | `9092`, `9093`, `9094` (PLAINTEXT), `9095`–`9097` (SSL) |
| Secondary cluster   | `9192`, `9193`, `9194`                                  |
| Kafka Connect       | `8083`                                                  |
| Zookeeper (primary) | `2181`                                                  |

Проверка топиков:

```bash
docker exec kafkamarket-kafka-primary-1-1 kafka-topics \
  --bootstrap-server kafka-primary-1:29092 --list
```

## PostgreSQL

| Параметр        | Значение                         |
|-----------------|----------------------------------|
| host            | `localhost`                      |
| port            | `5432`                           |
| db              | `marketplace`                    |
| user / password | `marketplace` / `marketplace123` |

Таблица `products` создаётся при первом запуске CLIENT API или индексатора.

## Мониторинг

| Сервис        | URL                   | Доступ        |
|---------------|-----------------------|---------------|
| Grafana       | http://localhost:3000 | admin / admin |
| Prometheus    | http://localhost:9090 | -             |
| Alertmanager  | http://localhost:9091 | -             |
| HDFS NameNode | http://localhost:9870 | -             |
| Spark Master  | http://localhost:8080 | -             |

Метрики Kafka собираются через JMX Exporter → Prometheus. Дашборд «Kafka Marketplace Monitoring» подключается автоматически.

Тест алерта (падение брокера):

```bash
docker compose stop kafka-primary-1
docker compose logs alertmanager-webhook
docker compose start kafka-primary-1
```

## Остановка

```bash
docker compose down
docker compose down -v   # с удалением данных
```
