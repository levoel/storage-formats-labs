"""
05_table_services.py — Table services в Hudi: compaction, clustering, cleaning

Цели:
  - Запустить compaction на MOR-таблице и наблюдать слияние log → base
  - Запустить clustering на COW для оптимизации layout
  - Выполнить cleaning для удаления устаревших file slices
  - Измерить эффект каждой операции на файловую структуру
"""

import os
import shutil
import random
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, LongType, StringType, DoubleType, TimestampType,
)

random.seed(42)

DATA_DIR = "/app/data"
MOR_PATH = os.path.join(DATA_DIR, "orders_mor")
CLUSTER_PATH = os.path.join(DATA_DIR, "test_cluster")
HUDI_JAR = os.environ.get(
    "HUDI_BUNDLE_JAR",
    "/opt/hudi/hudi-spark3.5-bundle_2.12-1.0.1.jar",
)

spark = (
    SparkSession.builder
    .appName("HudiLabEx05")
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


def count_files(path: str) -> dict:
    """Считает base и log файлы в таблице."""
    base, log, total_size = 0, 0, 0
    for root, _, files in os.walk(path):
        if ".hoodie" in root:
            continue
        for f in files:
            fpath = os.path.join(root, f)
            size = os.path.getsize(fpath)
            total_size += size
            if f.endswith(".parquet"):
                base += 1
            elif ".log." in f:
                log += 1
    return {"base": base, "log": log, "total_size": total_size}


# ── Упражнение 1: Состояние MOR до compaction ───────────────────────
print("=" * 60)
print("Упражнение 1: Состояние MOR-таблицы до compaction")
print("=" * 60)

before = count_files(MOR_PATH)
print(f"\n  Base files: {before['base']}")
print(f"  Log files:  {before['log']}")
print(f"  Total size: {before['total_size']:,} bytes")

# Показать log файлы
print("\n  Log файлы (обновления, не слитые с base):")
for root, _, files in os.walk(MOR_PATH):
    if ".hoodie" in root:
        continue
    for f in sorted(files):
        if ".log." in f:
            size = os.path.getsize(os.path.join(root, f))
            partition = os.path.basename(root)
            print(f"    {partition}/{f}  ({size:,} bytes)")


# ── Упражнение 2: Запуск inline compaction ───────────────────────────
print("\n" + "=" * 60)
print("Упражнение 2: Compaction — слияние log → base files")
print("=" * 60)
print("""
Compaction в MOR: читает base file + все log files для FileGroup,
мержит записи, создаёт новый base file. Log файлы помечаются для cleaning.
""")

# Создаём свежую MOR-таблицу для контролируемого эксперимента
COMPACT_PATH = os.path.join(DATA_DIR, "test_compaction")
if os.path.exists(COMPACT_PATH):
    shutil.rmtree(COMPACT_PATH)

# Insert
rows = [
    (i, random.choice(["eu-west", "us-east"]),
     random.choice(["pending", "confirmed"]),
     round(random.uniform(10.0, 500.0), 2),
     random.randint(1000, 9999), datetime(2024, 1, 1))
    for i in range(1, 101)
]
df = spark.createDataFrame(rows, schema=SCHEMA)
(
    df.write.format("hudi")
    .option("hoodie.table.name", "test_compaction")
    .option("hoodie.datasource.write.recordkey.field", "order_id")
    .option("hoodie.datasource.write.precombine.field", "updated_at")
    .option("hoodie.datasource.write.partitionpath.field", "region")
    .option("hoodie.datasource.write.table.type", "MERGE_ON_READ")
    .option("hoodie.datasource.write.operation", "insert")
    .option("hoodie.insert.shuffle.parallelism", "2")
    .mode("overwrite")
    .save(COMPACT_PATH)
)

# 3 раунда upsert → накапливаем log файлы
for round_num in range(1, 4):
    update_rows = [
        (i, random.choice(["eu-west", "us-east"]),
         f"round_{round_num}", round(random.uniform(10.0, 500.0), 2),
         random.randint(1000, 9999), datetime(2024, 1, 1 + round_num))
        for i in range(1, 31)
    ]
    df_up = spark.createDataFrame(update_rows, schema=SCHEMA)
    (
        df_up.write.format("hudi")
        .option("hoodie.table.name", "test_compaction")
        .option("hoodie.datasource.write.recordkey.field", "order_id")
        .option("hoodie.datasource.write.precombine.field", "updated_at")
        .option("hoodie.datasource.write.partitionpath.field", "region")
        .option("hoodie.datasource.write.table.type", "MERGE_ON_READ")
        .option("hoodie.datasource.write.operation", "upsert")
        .option("hoodie.upsert.shuffle.parallelism", "2")
        .mode("append")
        .save(COMPACT_PATH)
    )

before_compact = count_files(COMPACT_PATH)
print(f"\n  До compaction:")
print(f"    Base: {before_compact['base']}, Log: {before_compact['log']}, "
      f"Size: {before_compact['total_size']:,} bytes")

# Запускаем inline compaction через Spark SQL
spark.read.format("hudi").load(COMPACT_PATH).createOrReplaceTempView("test_compact")
try:
    spark.sql("CALL run_compaction(op => 'run', path => '{}')".format(COMPACT_PATH))
    print("  ✓ Compaction выполнен через CALL run_compaction")
except Exception as e:
    print(f"  ⚠ CALL run_compaction: {e}")
    # Альтернативный подход — чтение с inline compaction
    print("  Попытка через inline compaction на следующем upsert...")
    dummy_rows = [(999, "eu-west", "compact_trigger", 1.0, 1000, datetime(2024, 7, 1))]
    df_dummy = spark.createDataFrame(dummy_rows, schema=SCHEMA)
    (
        df_dummy.write.format("hudi")
        .option("hoodie.table.name", "test_compaction")
        .option("hoodie.datasource.write.recordkey.field", "order_id")
        .option("hoodie.datasource.write.precombine.field", "updated_at")
        .option("hoodie.datasource.write.partitionpath.field", "region")
        .option("hoodie.datasource.write.table.type", "MERGE_ON_READ")
        .option("hoodie.datasource.write.operation", "upsert")
        .option("hoodie.compact.inline", "true")
        .option("hoodie.compact.inline.max.delta.commits", "1")
        .option("hoodie.upsert.shuffle.parallelism", "2")
        .mode("append")
        .save(COMPACT_PATH)
    )
    print("  ✓ Inline compaction triggered")

after_compact = count_files(COMPACT_PATH)
print(f"\n  После compaction:")
print(f"    Base: {after_compact['base']}, Log: {after_compact['log']}, "
      f"Size: {after_compact['total_size']:,} bytes")


# ── Упражнение 3: Clustering ────────────────────────────────────────
print("\n" + "=" * 60)
print("Упражнение 3: Clustering — реорганизация layout")
print("=" * 60)
print("""
Clustering объединяет маленькие файлы и/или пересортирует данные.
Полезно после множества мелких upsert-ов, когда файлы фрагментированы.
""")

if os.path.exists(CLUSTER_PATH):
    shutil.rmtree(CLUSTER_PATH)

# Создаём COW-таблицу с множеством мелких файлов
for batch in range(5):
    rows = [
        (batch * 50 + i, random.choice(["eu-west", "us-east", "ap-south"]),
         random.choice(["pending", "shipped"]),
         round(random.uniform(10.0, 500.0), 2),
         random.randint(1000, 9999), datetime(2024, 1, 1))
        for i in range(1, 51)
    ]
    df = spark.createDataFrame(rows, schema=SCHEMA)
    mode = "overwrite" if batch == 0 else "append"
    operation = "insert" if batch == 0 else "upsert"
    (
        df.write.format("hudi")
        .option("hoodie.table.name", "test_cluster")
        .option("hoodie.datasource.write.recordkey.field", "order_id")
        .option("hoodie.datasource.write.precombine.field", "updated_at")
        .option("hoodie.datasource.write.partitionpath.field", "region")
        .option("hoodie.datasource.write.table.type", "COPY_ON_WRITE")
        .option("hoodie.datasource.write.operation", operation)
        .option("hoodie.insert.shuffle.parallelism", "2")
        .option("hoodie.upsert.shuffle.parallelism", "2")
        .mode(mode)
        .save(CLUSTER_PATH)
    )

before_cluster = count_files(CLUSTER_PATH)
print(f"\n  До clustering:")
print(f"    Base files: {before_cluster['base']}")
print(f"    Total size: {before_cluster['total_size']:,} bytes")

# Clustering через inline
try:
    spark.sql("CALL run_clustering(path => '{}')".format(CLUSTER_PATH))
    print("  ✓ Clustering выполнен через CALL run_clustering")
except Exception as e:
    print(f"  ⚠ CALL run_clustering: {e}")
    print("  Clustering может потребовать дополнительной конфигурации в standalone Spark")

after_cluster = count_files(CLUSTER_PATH)
print(f"\n  После clustering:")
print(f"    Base files: {after_cluster['base']}")
print(f"    Total size: {after_cluster['total_size']:,} bytes")


# ── Упражнение 4: Cleaning ──────────────────────────────────────────
print("\n" + "=" * 60)
print("Упражнение 4: Cleaning — удаление устаревших file slices")
print("=" * 60)
print("""
Cleaning удаляет старые версии файлов, которые больше не нужны
для time travel (за пределами retain window). Освобождает место.
""")

# Показать timeline instants
hoodie_dir = os.path.join(COMPACT_PATH, ".hoodie")
if os.path.exists(hoodie_dir):
    all_instants = sorted(
        f for f in os.listdir(hoodie_dir)
        if not f.startswith("hoodie.") and not f.startswith(".")
        and os.path.isfile(os.path.join(hoodie_dir, f))
    )
    clean_instants = [f for f in all_instants if ".clean" in f]
    print(f"\n  Timeline instants в test_compaction: {len(all_instants)}")
    print(f"  Clean instants: {len(clean_instants)}")

    if clean_instants:
        for ci in clean_instants:
            print(f"    🧹 {ci}")
    else:
        print("  (Cleaning ещё не запускался или нет устаревших файлов)")

spark.stop()

# Cleanup
for path in [COMPACT_PATH, CLUSTER_PATH]:
    if os.path.exists(path):
        shutil.rmtree(path)


# ── Задания для самостоятельной работы ────────────────────────────────
print("\n" + "=" * 60)
print("📝 Задания для самостоятельной работы:")
print("=" * 60)
print("""
1. Создайте MOR-таблицу с 10 раундами upsert. Запустите compaction
   и замерьте, сколько log файлов было поглощено. Как изменился
   размер base файлов?

2. Настройте inline cleaning с hoodie.cleaner.commits.retained=2
   и hoodie.keep.min.commits=3. Выполните несколько upsert-ов
   и проверьте, удаляются ли старые file slices автоматически.

3. Попробуйте clustering с сортировкой по amount:
   hoodie.clustering.plan.strategy.sort.columns=amount
   Проверьте min/max statistics файлов до и после.

4. Сравните размер .hoodie/ директории до и после compaction + cleaning.
   Сколько места освобождают table services?
""")
