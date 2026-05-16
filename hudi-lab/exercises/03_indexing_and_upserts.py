"""
03_indexing_and_upserts.py — Индексация и upsert в Hudi через PySpark

Цели:
  - Понять роль record index при upsert (как Hudi находит нужный FileGroup)
  - Сравнить Bloom filter index и Simple index по файловой структуре
  - Выполнить upsert и проследить, какие файлы были затронуты
  - Измерить эффект индекса на количество сканируемых файлов
"""

import os
import time
import shutil

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, LongType, StringType, DoubleType, TimestampType,
)
from datetime import datetime
import random

random.seed(123)

DATA_DIR = "/app/data"
HUDI_JAR = os.environ.get(
    "HUDI_BUNDLE_JAR",
    "/opt/hudi/hudi-spark3.5-bundle_2.12-1.0.1.jar",
)

spark = (
    SparkSession.builder
    .appName("HudiLabEx03")
    .master("local[*]")
    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
    .config("spark.jars", HUDI_JAR)
    .config("spark.driver.memory", "1g")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

SCHEMA = StructType([
    StructField("order_id", LongType(), False),
    StructField("region", StringType(), False),
    StructField("status", StringType(), False),
    StructField("amount", DoubleType(), False),
    StructField("customer_id", LongType(), False),
    StructField("updated_at", TimestampType(), False),
])


def count_parquet_files(path: str) -> int:
    """Считает Parquet-файлы в таблице."""
    count = 0
    for root, _, files in os.walk(path):
        if ".hoodie" in root:
            continue
        count += sum(1 for f in files if f.endswith(".parquet"))
    return count


def create_test_table(path: str, index_type: str = "BLOOM") -> None:
    """Создаёт тестовую COW-таблицу с указанным типом индекса."""
    if os.path.exists(path):
        shutil.rmtree(path)

    rows = [
        (i, random.choice(["eu-west", "eu-east", "us-east"]),
         random.choice(["pending", "confirmed", "shipped"]),
         round(random.uniform(10.0, 500.0), 2),
         random.randint(1000, 9999),
         datetime(2024, 1, 1))
        for i in range(1, 201)
    ]
    df = spark.createDataFrame(rows, schema=SCHEMA)

    (
        df.write.format("hudi")
        .option("hoodie.table.name", f"test_{index_type.lower()}")
        .option("hoodie.datasource.write.recordkey.field", "order_id")
        .option("hoodie.datasource.write.precombine.field", "updated_at")
        .option("hoodie.datasource.write.partitionpath.field", "region")
        .option("hoodie.datasource.write.operation", "insert")
        .option("hoodie.datasource.write.table.type", "COPY_ON_WRITE")
        .option("hoodie.index.type", index_type)
        .option("hoodie.insert.shuffle.parallelism", "2")
        .mode("overwrite")
        .save(path)
    )


# ── Упражнение 1: Bloom filter index ────────────────────────────────
print("=" * 60)
print("Упражнение 1: Upsert с Bloom filter index")
print("=" * 60)
print("""
Bloom filter index — дефолтный в Hudi. При upsert для каждой входящей
записи проверяется Bloom filter в base files, чтобы определить,
в каком FileGroup находится существующая запись.
""")

BLOOM_PATH = os.path.join(DATA_DIR, "test_bloom")
create_test_table(BLOOM_PATH, "BLOOM")

files_before = count_parquet_files(BLOOM_PATH)
print(f"  Файлов до upsert: {files_before}")

# Upsert: обновляем 20 записей + 10 новых
upsert_rows = [
    (i, "eu-west", "delivered", round(random.uniform(10.0, 500.0), 2),
     random.randint(1000, 9999), datetime(2024, 6, 1))
    for i in range(1, 21)
] + [
    (200 + i, "us-east", "pending", round(random.uniform(10.0, 500.0), 2),
     random.randint(1000, 9999), datetime(2024, 6, 1))
    for i in range(1, 11)
]

df_upsert = spark.createDataFrame(upsert_rows, schema=SCHEMA)
start_time = time.time()
(
    df_upsert.write.format("hudi")
    .option("hoodie.table.name", "test_bloom")
    .option("hoodie.datasource.write.recordkey.field", "order_id")
    .option("hoodie.datasource.write.precombine.field", "updated_at")
    .option("hoodie.datasource.write.partitionpath.field", "region")
    .option("hoodie.datasource.write.operation", "upsert")
    .option("hoodie.datasource.write.table.type", "COPY_ON_WRITE")
    .option("hoodie.index.type", "BLOOM")
    .option("hoodie.upsert.shuffle.parallelism", "2")
    .mode("append")
    .save(BLOOM_PATH)
)
bloom_time = time.time() - start_time

files_after = count_parquet_files(BLOOM_PATH)
print(f"  Файлов после upsert: {files_after}")
print(f"  Новых файлов: {files_after - files_before}")
print(f"  Время upsert: {bloom_time:.2f}s")


# ── Упражнение 2: Simple index ──────────────────────────────────────
print("\n" + "=" * 60)
print("Упражнение 2: Upsert с Simple index")
print("=" * 60)
print("""
Simple index сравнивает ключи входящих записей со ВСЕМИ записями
в таблице через join. Медленнее Bloom на больших таблицах,
но проще и надёжнее (нет false positives).
""")

SIMPLE_PATH = os.path.join(DATA_DIR, "test_simple")
create_test_table(SIMPLE_PATH, "SIMPLE")

files_before = count_parquet_files(SIMPLE_PATH)
print(f"  Файлов до upsert: {files_before}")

start_time = time.time()
(
    df_upsert.write.format("hudi")
    .option("hoodie.table.name", "test_simple")
    .option("hoodie.datasource.write.recordkey.field", "order_id")
    .option("hoodie.datasource.write.precombine.field", "updated_at")
    .option("hoodie.datasource.write.partitionpath.field", "region")
    .option("hoodie.datasource.write.operation", "upsert")
    .option("hoodie.datasource.write.table.type", "COPY_ON_WRITE")
    .option("hoodie.index.type", "SIMPLE")
    .option("hoodie.upsert.shuffle.parallelism", "2")
    .mode("append")
    .save(SIMPLE_PATH)
)
simple_time = time.time() - start_time

files_after = count_parquet_files(SIMPLE_PATH)
print(f"  Файлов после upsert: {files_after}")
print(f"  Новых файлов: {files_after - files_before}")
print(f"  Время upsert: {simple_time:.2f}s")


# ── Упражнение 3: Верификация upsert ────────────────────────────────
print("\n" + "=" * 60)
print("Упражнение 3: Верификация — обновлённые записи")
print("=" * 60)

df_bloom = spark.read.format("hudi").load(BLOOM_PATH)
df_simple = spark.read.format("hudi").load(SIMPLE_PATH)

print(f"\n  Bloom index таблица: {df_bloom.count()} строк")
print(f"  Simple index таблица: {df_simple.count()} строк")

# Проверяем, что обновления применились
for label, df in [("Bloom", df_bloom), ("Simple", df_simple)]:
    delivered = df.filter("status = 'delivered' AND order_id <= 20").count()
    print(f"\n  {label}: записей order_id 1–20 со status='delivered': {delivered}")


# ── Упражнение 4: Анализ commit metadata ────────────────────────────
print("\n" + "=" * 60)
print("Упражнение 4: Сравнение commit metadata Bloom vs Simple")
print("=" * 60)

import json

for label, path in [("Bloom", BLOOM_PATH), ("Simple", SIMPLE_PATH)]:
    hoodie_dir = os.path.join(path, ".hoodie")
    commits = sorted(
        f for f in os.listdir(hoodie_dir)
        if f.endswith(".commit") and not f.endswith(".inflight")
    )
    if len(commits) >= 2:
        # Последний commit — это upsert
        with open(os.path.join(hoodie_dir, commits[-1])) as f:
            try:
                meta = json.loads(f.read())
                print(f"\n  {label} upsert commit ({commits[-1]}):")
                print(f"    operationType:       {meta.get('operationType', 'N/A')}")
                print(f"    totalRecordsWritten: {meta.get('totalRecordsWritten', 'N/A')}")
                print(f"    totalUpdateRecords:  {meta.get('totalUpdateRecordsWritten', 'N/A')}")
                print(f"    totalInsertRecords:  {meta.get('totalInsertRecordsWritten', 'N/A')}")
            except json.JSONDecodeError:
                print(f"\n  {label}: commit не в JSON-формате (Avro-encoded)")

spark.stop()

# Cleanup
for path in [BLOOM_PATH, SIMPLE_PATH]:
    if os.path.exists(path):
        shutil.rmtree(path)


# ── Задания для самостоятельной работы ────────────────────────────────
print("\n" + "=" * 60)
print("📝 Задания для самостоятельной работы:")
print("=" * 60)
print("""
1. Создайте таблицу с 10 000 записей и замерьте время upsert 500 строк
   с Bloom vs Simple index. Как масштабируется разница?

2. Включите hoodie.index.type=RECORD_INDEX (Hudi 1.0+) и сравните
   с Bloom. Record index хранит mapping в отдельной внутренней таблице.

3. Проведите upsert, где ВСЕ записи — новые (нет совпадений по ключу).
   Как изменяется время по сравнению со смешанным upsert?

4. Добавьте bucket index (hoodie.index.type=BUCKET,
   hoodie.bucket.index.num.buckets=4). Как распределяются файлы?
""")
