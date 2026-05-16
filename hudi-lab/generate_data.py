"""
generate_data.py — Создаёт Hudi-таблицы (COW и MOR) через PySpark для упражнений.

Требует PySpark + hudi-spark-bundle JAR (путь в $HUDI_BUNDLE_JAR).

Результат: data/ содержит две таблицы:
  data/orders_cow/ — Copy-On-Write таблица с 5 версиями:
    v1: Initial insert (500 orders)
    v2: Upsert (обновление 50 заказов + 100 новых)
    v3: Delete (удаление cancelled заказов)
    v4: Upsert (200 orders, новый регион sa-east)
    v5: Bulk insert (300 orders для clustering)

  data/orders_mor/ — Merge-On-Read таблица с 3 версиями:
    v1: Initial insert (500 orders)
    v2: Upsert (обновление 100 заказов — записываются в log file)
    v3: Upsert (ещё 50 обновлений — накопление log файлов)

Партиционирование по region, record key = order_id, precombine = updated_at.
"""

import os
import random
from datetime import datetime, timedelta

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, LongType, StringType, DoubleType, TimestampType,
)

random.seed(42)

DATA_DIR = "/app/data"
COW_PATH = os.path.join(DATA_DIR, "orders_cow")
MOR_PATH = os.path.join(DATA_DIR, "orders_mor")
os.makedirs(DATA_DIR, exist_ok=True)

HUDI_JAR = os.environ.get(
    "HUDI_BUNDLE_JAR",
    "/opt/hudi/hudi-spark3.5-bundle_2.12-1.0.1.jar",
)

# --- SparkSession с Hudi ---
spark = (
    SparkSession.builder
    .appName("HudiLabDataGen")
    .master("local[*]")
    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
    .config("spark.jars", HUDI_JAR)
    .config("spark.driver.memory", "1g")
    .config("spark.sql.warehouse.dir", DATA_DIR)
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

REGIONS = ["eu-west", "eu-east", "us-east", "us-west", "ap-south"]
STATUSES = ["pending", "confirmed", "shipped", "delivered", "cancelled"]
BASE_DATE = datetime(2024, 1, 1)


def generate_rows(start_id: int, count: int, regions: list[str] | None = None):
    """Генерирует список строк заказов."""
    if regions is None:
        regions = REGIONS
    rows = []
    for i in range(count):
        rows.append((
            start_id + i,
            random.choice(regions),
            random.choice(STATUSES),
            round(random.uniform(9.99, 499.99), 2),
            random.randint(1000, 9999),
            BASE_DATE + timedelta(
                days=random.randint(0, 180),
                hours=random.randint(0, 23),
                minutes=random.randint(0, 59),
            ),
        ))
    return rows


HUDI_COMMON = {
    "hoodie.table.name": "orders",
    "hoodie.datasource.write.recordkey.field": "order_id",
    "hoodie.datasource.write.precombine.field": "updated_at",
    "hoodie.datasource.write.partitionpath.field": "region",
    "hoodie.datasource.write.keygenerator.class": "org.apache.hudi.keygen.SimpleKeyGenerator",
    "hoodie.upsert.shuffle.parallelism": "2",
    "hoodie.insert.shuffle.parallelism": "2",
}


def write_hudi(df, path: str, table_type: str, operation: str = "upsert"):
    """Записывает DataFrame в Hudi-таблицу."""
    writer = (
        df.write
        .format("hudi")
        .options(**HUDI_COMMON)
        .option("hoodie.datasource.write.table.type", table_type)
        .option("hoodie.datasource.write.operation", operation)
        .option("hoodie.table.name", f"orders_{table_type.lower()}")
    )
    writer.mode("append").save(path)


# ═══════════════════════════════════════════════════════════════
# COW-таблица
# ═══════════════════════════════════════════════════════════════

print("=" * 60)
print("Создание COW-таблицы: data/orders_cow/")
print("=" * 60)

# v1: Initial insert
print("\nVersion 1: Initial insert (500 orders)...")
rows = generate_rows(1, 500)
df = spark.createDataFrame(rows, schema=SCHEMA)
write_hudi(df, COW_PATH, "COPY_ON_WRITE", "insert")
print("  ✓ 500 rows inserted")

# v2: Upsert — обновляем 50 + добавляем 100
print("\nVersion 2: Upsert (50 updates + 100 new orders)...")
update_rows = [
    (i, random.choice(REGIONS), "returned", round(random.uniform(9.99, 499.99), 2),
     random.randint(1000, 9999), datetime(2024, 6, 15))
    for i in range(1, 51)
]
new_rows = generate_rows(501, 100)
df = spark.createDataFrame(update_rows + new_rows, schema=SCHEMA)
write_hudi(df, COW_PATH, "COPY_ON_WRITE", "upsert")
print("  ✓ 150 rows upserted (50 updates + 100 inserts)")

# v3: Delete cancelled orders
print("\nVersion 3: Delete cancelled orders...")
df_all = spark.read.format("hudi").load(COW_PATH)
cancelled_ids = [
    row.order_id for row in df_all.filter("status = 'cancelled'").select("order_id").collect()
]
if cancelled_ids:
    delete_rows = [
        (oid, "eu-west", "cancelled", 0.0, 0, datetime(2024, 7, 1))
        for oid in cancelled_ids[:30]
    ]
    df_del = spark.createDataFrame(delete_rows, schema=SCHEMA)
    (
        df_del.write.format("hudi")
        .options(**HUDI_COMMON)
        .option("hoodie.datasource.write.table.type", "COPY_ON_WRITE")
        .option("hoodie.datasource.write.operation", "delete")
        .option("hoodie.table.name", "orders_copy_on_write")
        .mode("append")
        .save(COW_PATH)
    )
    print(f"  ✓ {min(30, len(cancelled_ids))} cancelled orders deleted")
else:
    print("  ⚠ Нет cancelled заказов для удаления")

# v4: Upsert с новым регионом
print("\nVersion 4: Upsert (200 orders, region=sa-east)...")
rows = generate_rows(601, 200, regions=["sa-east"])
df = spark.createDataFrame(rows, schema=SCHEMA)
write_hudi(df, COW_PATH, "COPY_ON_WRITE", "upsert")
print("  ✓ 200 rows upserted with region=sa-east")

# v5: Bulk insert для clustering
print("\nVersion 5: Bulk insert (300 orders)...")
rows = generate_rows(801, 300)
df = spark.createDataFrame(rows, schema=SCHEMA)
write_hudi(df, COW_PATH, "COPY_ON_WRITE", "bulk_insert")
print("  ✓ 300 rows bulk inserted")


# ═══════════════════════════════════════════════════════════════
# MOR-таблица
# ═══════════════════════════════════════════════════════════════

print("\n" + "=" * 60)
print("Создание MOR-таблицы: data/orders_mor/")
print("=" * 60)

# v1: Initial insert
print("\nVersion 1: Initial insert (500 orders)...")
rows = generate_rows(1, 500)
df = spark.createDataFrame(rows, schema=SCHEMA)
write_hudi(df, MOR_PATH, "MERGE_ON_READ", "insert")
print("  ✓ 500 rows inserted")

# v2: Upsert — log files
print("\nVersion 2: Upsert (100 updates → log files)...")
update_rows = [
    (i, random.choice(REGIONS), "shipped", round(random.uniform(9.99, 499.99), 2),
     random.randint(1000, 9999), datetime(2024, 6, 20))
    for i in range(1, 101)
]
df = spark.createDataFrame(update_rows, schema=SCHEMA)
write_hudi(df, MOR_PATH, "MERGE_ON_READ", "upsert")
print("  ✓ 100 rows upserted (written to log files)")

# v3: Ещё один upsert — накопление log файлов
print("\nVersion 3: Upsert (ещё 50 updates → accumulating logs)...")
update_rows = [
    (i, random.choice(REGIONS), "delivered", round(random.uniform(9.99, 499.99), 2),
     random.randint(1000, 9999), datetime(2024, 7, 10))
    for i in range(50, 100)
]
df = spark.createDataFrame(update_rows, schema=SCHEMA)
write_hudi(df, MOR_PATH, "MERGE_ON_READ", "upsert")
print("  ✓ 50 rows upserted (log files accumulating)")


# ═══════════════════════════════════════════════════════════════
# Summary
# ═══════════════════════════════════════════════════════════════

print(f"\n{'=' * 60}")
print("✅ Hudi-таблицы созданы")
print(f"{'=' * 60}")

for label, path in [("COW", COW_PATH), ("MOR", MOR_PATH)]:
    df = spark.read.format("hudi").load(path)
    print(f"\n  {label}: {path}")
    print(f"    Rows: {df.count():,}")
    print(f"    Partitions (region): {sorted([r.region for r in df.select('region').distinct().collect()])}")

    # Подсчёт файлов в .hoodie/
    hoodie_dir = os.path.join(path, ".hoodie")
    if os.path.exists(hoodie_dir):
        instants = [f for f in os.listdir(hoodie_dir) if f.endswith(('.commit', '.deltacommit', '.clean', '.rollback'))]
        print(f"    Timeline instants: {len(instants)}")

spark.stop()
