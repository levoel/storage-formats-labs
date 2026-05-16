"""
04_bucket_partition.py — Bucket и partition design в Paimon

Цели:
  - Понять, как bucket assignment работает (hash от primary key)
  - Сравнить распределение данных при разном количестве buckets
  - Увидеть, как partition + bucket определяют физический layout
  - Изучить data distribution и skew detection
"""

import os
import random
import shutil

import pyarrow as pa
from pypaimon import CatalogFactory, Schema

random.seed(42)

DATA_DIR = "/app/data"
WAREHOUSE_DIR = os.path.join(DATA_DIR, "warehouse")
TEST_WAREHOUSE = os.path.join(DATA_DIR, "test_bucket")

if os.path.exists(TEST_WAREHOUSE):
    shutil.rmtree(TEST_WAREHOUSE)

catalog = CatalogFactory.create({
    "warehouse": f"file://{TEST_WAREHOUSE}",
})
catalog.create_database("test", False)


def write_to_table(table, data: pa.Table) -> None:
    """Записывает данные."""
    wb = table.new_batch_write_builder()
    tw = wb.new_write()
    tc = wb.new_commit()
    tw.write_arrow(data)
    tc.commit(tw.prepare_commit())
    tw.close()
    tc.close()


def read_table(table) -> pa.Table:
    """Читает все данные."""
    rb = table.new_read_builder()
    tr = rb.new_read()
    splits = rb.new_scan().plan().splits()
    return tr.to_arrow(splits)


def analyze_bucket_distribution(table_dir: str) -> dict:
    """Анализирует распределение данных по bucket-ам."""
    buckets = {}
    for root, dirs, files in os.walk(table_dir):
        dirname = os.path.basename(root)
        if dirname.startswith("bucket-"):
            bucket_id = dirname
            file_count = 0
            total_size = 0
            for f in files:
                if "snapshot" not in f and "schema" not in f and "manifest" not in f:
                    fp = os.path.join(root, f)
                    file_count += 1
                    total_size += os.path.getsize(fp)
            parent = os.path.basename(os.path.dirname(root))
            key = f"{parent}/{bucket_id}"
            buckets[key] = {"files": file_count, "size": total_size}
    return buckets


REGIONS = ["eu-west", "eu-east", "us-east", "us-west", "ap-south"]


def generate_orders(count: int, regions: list | None = None) -> pa.Table:
    """Генерирует заказы."""
    if regions is None:
        regions = REGIONS
    return pa.table({
        "order_id": pa.array(list(range(1, count + 1)), type=pa.int64()),
        "region": pa.array([random.choice(regions) for _ in range(count)], type=pa.string()),
        "status": pa.array([random.choice(["pending", "shipped", "delivered"]) for _ in range(count)], type=pa.string()),
        "amount": pa.array([round(random.uniform(10.0, 500.0), 2) for _ in range(count)], type=pa.float64()),
    })


# ── Упражнение 1: 2 buckets vs 8 buckets ────────────────────────────
print("=" * 60)
print("Упражнение 1: Сравнение 2 vs 8 buckets")
print("=" * 60)
print("""
Bucket count определяет параллелизм записи и чтения.
Больше buckets = лучше параллелизм, но больше мелких файлов.
""")

for num_buckets in [2, 8]:
    table_name = f"test.orders_b{num_buckets}"
    schema = Schema(
        pa_schema=pa.schema([
            ("order_id", pa.int64()),
            ("region", pa.string()),
            ("status", pa.string()),
            ("amount", pa.float64()),
        ]),
        primary_keys=["order_id"],
        partition_keys=["region"],
        options={
            "bucket": str(num_buckets),
            "merge-engine": "deduplicate",
        },
    )
    catalog.create_table(table_name, schema, False)
    table = catalog.get_table(table_name)

    data = generate_orders(500)
    write_to_table(table, data)

    # Анализ распределения
    table_dir = os.path.join(TEST_WAREHOUSE, "test.db", f"orders_b{num_buckets}")
    distribution = analyze_bucket_distribution(table_dir)

    print(f"\n  {num_buckets} buckets:")
    print(f"    Partition/bucket combinations: {len(distribution)}")
    for key, info in sorted(distribution.items()):
        print(f"      {key}: {info['files']} файлов, {info['size']:,} bytes")

    total_files = sum(v["files"] for v in distribution.values())
    total_size = sum(v["size"] for v in distribution.values())
    print(f"    Итого: {total_files} файлов, {total_size:,} bytes")


# ── Упражнение 2: Таблица без partition (только buckets) ─────────────
print("\n" + "=" * 60)
print("Упражнение 2: Только buckets без partitioning")
print("=" * 60)

no_part_schema = Schema(
    pa_schema=pa.schema([
        ("order_id", pa.int64()),
        ("region", pa.string()),
        ("status", pa.string()),
        ("amount", pa.float64()),
    ]),
    primary_keys=["order_id"],
    options={
        "bucket": "4",
        "merge-engine": "deduplicate",
    },
)
catalog.create_table("test.orders_no_partition", no_part_schema, False)
table_np = catalog.get_table("test.orders_no_partition")
write_to_table(table_np, generate_orders(500))

np_dir = os.path.join(TEST_WAREHOUSE, "test.db", "orders_no_partition")
np_dist = analyze_bucket_distribution(np_dir)

print(f"\n  Без partition (4 buckets):")
for key, info in sorted(np_dist.items()):
    print(f"    {key}: {info['files']} файлов, {info['size']:,} bytes")


# ── Упражнение 3: Skew detection ────────────────────────────────────
print("\n" + "=" * 60)
print("Упражнение 3: Data skew — неравномерное распределение")
print("=" * 60)
print("""
Если одна партиция получает непропорционально много данных,
bucket distribution внутри неё может быть неравномерной.
""")

# Создаём данные с сильным skew: 80% в eu-west
skewed_data = pa.table({
    "order_id": pa.array(list(range(1, 501)), type=pa.int64()),
    "region": pa.array(
        ["eu-west"] * 400 + [random.choice(["us-east", "ap-south"]) for _ in range(100)],
        type=pa.string(),
    ),
    "status": pa.array([random.choice(["pending", "shipped"]) for _ in range(500)], type=pa.string()),
    "amount": pa.array([round(random.uniform(10.0, 500.0), 2) for _ in range(500)], type=pa.float64()),
})

skew_schema = Schema(
    pa_schema=pa.schema([
        ("order_id", pa.int64()),
        ("region", pa.string()),
        ("status", pa.string()),
        ("amount", pa.float64()),
    ]),
    primary_keys=["order_id"],
    partition_keys=["region"],
    options={"bucket": "4"},
)
catalog.create_table("test.orders_skewed", skew_schema, False)
table_skewed = catalog.get_table("test.orders_skewed")
write_to_table(table_skewed, skewed_data)

skew_dir = os.path.join(TEST_WAREHOUSE, "test.db", "orders_skewed")
skew_dist = analyze_bucket_distribution(skew_dir)

print(f"\n  Skewed distribution (80% eu-west):")
for key, info in sorted(skew_dist.items()):
    pct = "⚠ HOT" if info["size"] > 5000 else ""
    print(f"    {key}: {info['files']} файлов, {info['size']:,} bytes  {pct}")


# ── Упражнение 4: Верификация корректности ──────────────────────────
print("\n" + "=" * 60)
print("Упражнение 4: Верификация — данные корректны независимо от bucket count")
print("=" * 60)

for num_buckets in [2, 8]:
    table = catalog.get_table(f"test.orders_b{num_buckets}")
    result = read_table(table)
    print(f"\n  {num_buckets} buckets:")
    print(f"    Rows: {result.num_rows}")
    print(f"    Unique order_ids: {len(set(result.column('order_id').to_pylist()))}")
    regions = result.column("region").to_pylist()
    region_counts = {}
    for r in regions:
        region_counts[r] = region_counts.get(r, 0) + 1
    print(f"    Region distribution: {dict(sorted(region_counts.items()))}")

# Cleanup
shutil.rmtree(TEST_WAREHOUSE, ignore_errors=True)


# ── Задания для самостоятельной работы ────────────────────────────────
print("\n" + "=" * 60)
print("📝 Задания для самостоятельной работы:")
print("=" * 60)
print("""
1. Создайте таблицу с bucket=-1 (dynamic bucket mode).
   Как Paimon выбирает количество bucket-ов автоматически?

2. Добавьте 10 000 записей с равномерным распределением по 10 регионам.
   Сравните файловые структуры для bucket=2, 4, 8, 16.
   При каком значении достигается лучший баланс?

3. Выполните cross-partition update: переместите order_id=1
   из eu-west в us-east. Что происходит с файлами?
   Hint: в Paimon cross-partition update = delete + insert.

4. Измерьте скорость чтения с фильтром по partition.
   Сколько bucket-файлов сканируется при region='eu-west'?
""")
