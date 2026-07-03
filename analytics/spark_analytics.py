import uuid
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, count, desc, to_json, struct

HDFS_NAMENODE = "hdfs://namenode:8020"
HDFS_DATA_PATH = "/marketplace/products"
KAFKA_BOOTSTRAP = "kafka-primary-1:29092,kafka-primary-2:29093,kafka-primary-3:29094"
TOPIC_ANALYTICS_RECOMMENDATIONS = "analytics.recommendations"


def run():
    """Строит аналитику по HDFS и публикует рекомендации в analytics.recommendations."""
    spark = (
        SparkSession.builder
        .appName("MarketplaceAnalytics")
        .config("spark.hadoop.fs.defaultFS", HDFS_NAMENODE)
        .getOrCreate()
    )

    hdfs_path = f"{HDFS_NAMENODE}{HDFS_DATA_PATH}/*.json"
    print(f"[SPARK] Читаю данные из {hdfs_path}")

    try:
        df = spark.read.json(hdfs_path)
    except Exception as e:
        print(f"[SPARK] Нет данных в HDFS ({e}). Завершение.")
        spark.stop()
        return

    if df.rdd.isEmpty():
        print("[SPARK] HDFS пуст. Завершение.")
        spark.stop()
        return

    df = df.withColumn("price_amount", col("price.amount").cast("double"))
    df = df.withColumn("price_currency", col("price.currency"))

    print("[SPARK] === Аналитика по категориям ===")
    category_stats = (
        df.groupBy("category")
        .agg(
            count("*").alias("product_count"),
            avg("price_amount").alias("avg_price"),
        )
        .orderBy(desc("product_count"))
    )
    category_stats.show(truncate=False)

    print("[SPARK] === Аналитика по магазинам ===")
    store_stats = (
        df.groupBy("store_id")
        .agg(count("*").alias("product_count"))
        .orderBy(desc("product_count"))
    )
    store_stats.show(truncate=False)

    recommendations = []
    top_categories = category_stats.collect()
    all_products = df.select("product_id", "name", "category", "price_amount", "brand").collect()

    for cat_row in top_categories[:3]:
        category = cat_row["category"]
        cat_products = [p for p in all_products if p["category"] == category][:2]
        for p in cat_products:
            recommendations.append({
                "recommendation_id": str(uuid.uuid4()),
                "product_id": p["product_id"],
                "product_name": p["name"],
                "category": p["category"],
                "brand": p["brand"],
                "price": float(p["price_amount"]) if p["price_amount"] else 0,
                "reason": f"Популярная категория: {category} ({cat_row['product_count']} товаров)",
                "score": round(cat_row["product_count"] / len(all_products), 2),
                "generated_at": datetime.now(timezone.utc).isoformat(),
            })

    rec_df = spark.createDataFrame(recommendations)
    (
        rec_df
        .select(col("product_id").alias("key"), to_json(struct("*")).alias("value"))
        .write
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("topic", TOPIC_ANALYTICS_RECOMMENDATIONS)
        .save()
    )

    for rec in recommendations:
        print(f"[SPARK] Рекомендация: {rec['product_name']} (балл={rec['score']})")
    print(f"[SPARK] Отправлено {len(recommendations)} рекомендаций в '{TOPIC_ANALYTICS_RECOMMENDATIONS}'")
    spark.stop()


if __name__ == "__main__":
    run()
