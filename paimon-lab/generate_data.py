"""
generate_data.py — Создаёт Paimon-таблицы через pypaimon для упражнений.

Использует чистый Python SDK (pypaimon), JVM не требуется.
Filesystem catalog в /app/data/warehouse.

Результат: data/warehouse/ содержит три таблицы:
  default.orders_pk   — primary-key таблица (deduplicate merge engine), 4 buckets
    Commit 1: Insert 500 orders
    Commit 2: Upsert 100 orders (обновление статуса)
    Commit 3: Upsert 50 orders (обновление суммы)

  default.orders_append — append-only таблица (без primary key)
    Commit 1: Append 300 events
    Commit 2: Append 200 events

  default.orders_agg — primary-key таблица с aggregate merge engine
    Commit 1: Insert 100 aggregated records
    Commit 2: Insert 100 updates (агрегируются при чтении)
"""

import os
import random
import shutil
from datetime import datetime, timedelta

import pyarrow as pa
from pypaimon import CatalogFactory, Schema

random.seed(42)

DATA_DIR = "/app/data"
WAREHOUSE_DIR = os.path.join(DATA_DIR, "warehouse")

# Очистка предыдущих данных
if os.path.exists(WAREHOUSE_DIR):
    shutil.rmtree(WAREHOUSE_DIR)
os.makedirs(WAREHOUSE_DIR, exist_ok=True)

# --- Инициализация каталога ---
print("Инициализация filesystem catalog...")
catalog = CatalogFactory.create({
    "warehouse": f"file://{WAREHOUSE_DIR}",
})
catalog.create_database("default", False)


# ═══════════════════════════════════════════════════════════════
# Вспомогательные функции
# ═══════════════════════════════════════════════════════════════

REGIONS = ["eu-west", "eu-east", "us-east", "us-west", "ap-south"]
STATUSES = ["pending", "confirmed", "shipped", "delivered", "cancelled"]
BASE_DATE = datetime(2024, 1, 1)

PA_SCHEMA = pa.schema([
    ("order_id", pa.int64()),
    ("region", pa.string()),
    ("status", pa.string()),
    ("amount", pa.float64()),
    ("customer_id", pa.int64()),
    ("order_date", pa.string()),
])


def generate_orders(start_id: int, count: int, regions: list | None = None) -> pa.Table:
    """Генерирует batch заказов как PyArrow Table."""
    if regions is None:
        regions = REGIONS

    return pa.table({
        "order_id": pa.array([start_id + i for i in range(count)], type=pa.int64()),
        "region": pa.array([random.choice(regions) for _ in range(count)], type=pa.string()),
        "status": pa.array([random.choice(STATUSES) for _ in range(count)], type=pa.string()),
        "amount": pa.array([round(random.uniform(9.99, 499.99), 2) for _ in range(count)], type=pa.float64()),
        "customer_id": pa.array([random.randint(1000, 9999) for _ in range(count)], type=pa.int64()),
        "order_date": pa.array(
            [(BASE_DATE + timedelta(days=random.randint(0, 180))).strftime("%Y-%m-%d") for _ in range(count)],
            type=pa.string(),
        ),
    })


def write_to_table(table, data: pa.Table) -> None:
    """Записывает данные в Paimon-таблицу (two-phase commit)."""
    write_builder = table.new_batch_write_builder()
    table_write = write_builder.new_write()
    table_commit = write_builder.new_commit()

    table_write.write_arrow(data)
    table_commit.commit(table_write.prepare_commit())

    table_write.close()
    table_commit.close()


def read_table(table) -> pa.Table:
    """Читает все данные из Paimon-таблицы."""
    read_builder = table.new_read_builder()
    table_read = read_builder.new_read()
    splits = read_builder.new_scan().plan().splits()
    return table_read.to_arrow(splits)


# ═══════════════════════════════════════════════════════════════
# Таблица 1: Primary-key (deduplicate merge engine)
# ═══════════════════════════════════════════════════════════════

print("\n" + "=" * 60)
print("Таблица 1: default.orders_pk (primary-key, deduplicate)")
print("=" * 60)

pk_schema = Schema(
    pa_schema=PA_SCHEMA,
    primary_keys=["order_id"],
    partition_keys=["region"],
    options={
        "bucket": "4",
        "merge-engine": "deduplicate",
        "changelog-producer": "input",
        "sequence.field": "order_date",
    },
    comment="Primary-key orders table with deduplicate merge engine",
)
catalog.create_table("default.orders_pk", pk_schema, False)
table_pk = catalog.get_table("default.orders_pk")

# Commit 1: Insert 500 orders
print("\n  Commit 1: Insert 500 orders...")
data1 = generate_orders(1, 500)
write_to_table(table_pk, data1)
print(f"  ✓ {data1.num_rows} rows written")

# Commit 2: Upsert 100 orders (обновление статуса)
print("  Commit 2: Upsert 100 orders (status → delivered)...")
update_data = pa.table({
    "order_id": pa.array(list(range(1, 101)), type=pa.int64()),
    "region": pa.array([random.choice(REGIONS) for _ in range(100)], type=pa.string()),
    "status": pa.array(["delivered"] * 100, type=pa.string()),
    "amount": pa.array([round(random.uniform(9.99, 499.99), 2) for _ in range(100)], type=pa.float64()),
    "customer_id": pa.array([random.randint(1000, 9999) for _ in range(100)], type=pa.int64()),
    "order_date": pa.array(["2024-07-01"] * 100, type=pa.string()),
})
write_to_table(table_pk, update_data)
print("  ✓ 100 rows upserted")

# Commit 3: Upsert 50 orders (обновление суммы)
print("  Commit 3: Upsert 50 orders (amount update)...")
amount_update = pa.table({
    "order_id": pa.array(list(range(50, 100)), type=pa.int64()),
    "region": pa.array([random.choice(REGIONS) for _ in range(50)], type=pa.string()),
    "status": pa.array(["shipped"] * 50, type=pa.string()),
    "amount": pa.array([round(random.uniform(500.0, 999.99), 2) for _ in range(50)], type=pa.float64()),
    "customer_id": pa.array([random.randint(1000, 9999) for _ in range(50)], type=pa.int64()),
    "order_date": pa.array(["2024-08-01"] * 50, type=pa.string()),
})
write_to_table(table_pk, amount_update)
print("  ✓ 50 rows upserted")

result = read_table(table_pk)
print(f"\n  Итого строк: {result.num_rows}")


# ═══════════════════════════════════════════════════════════════
# Таблица 2: Append-only (без primary key)
# ═══════════════════════════════════════════════════════════════

print("\n" + "=" * 60)
print("Таблица 2: default.orders_append (append-only)")
print("=" * 60)

append_schema = Schema(
    pa_schema=PA_SCHEMA,
    partition_keys=["region"],
    options={
        "bucket": "2",
    },
    comment="Append-only orders table — no deduplication",
)
catalog.create_table("default.orders_append", append_schema, False)
table_append = catalog.get_table("default.orders_append")

# Commit 1: 300 events
print("\n  Commit 1: Append 300 events...")
data_a1 = generate_orders(1, 300)
write_to_table(table_append, data_a1)
print(f"  ✓ {data_a1.num_rows} rows appended")

# Commit 2: 200 events
print("  Commit 2: Append 200 events...")
data_a2 = generate_orders(301, 200)
write_to_table(table_append, data_a2)
print(f"  ✓ {data_a2.num_rows} rows appended")

result_append = read_table(table_append)
print(f"\n  Итого строк: {result_append.num_rows}")


# ═══════════════════════════════════════════════════════════════
# Таблица 3: Aggregate merge engine
# ═══════════════════════════════════════════════════════════════

print("\n" + "=" * 60)
print("Таблица 3: default.orders_agg (aggregate merge engine)")
print("=" * 60)

AGG_SCHEMA = pa.schema([
    ("region", pa.string()),
    ("order_count", pa.int64()),
    ("total_amount", pa.float64()),
])

agg_schema = Schema(
    pa_schema=AGG_SCHEMA,
    primary_keys=["region"],
    options={
        "bucket": "2",
        "merge-engine": "aggregation",
        "fields.order_count.aggregate-function": "sum",
        "fields.total_amount.aggregate-function": "sum",
    },
    comment="Aggregation merge engine — sums order_count and total_amount per region",
)
catalog.create_table("default.orders_agg", agg_schema, False)
table_agg = catalog.get_table("default.orders_agg")

# Commit 1: Initial aggregates
print("\n  Commit 1: Insert initial aggregates...")
agg_data1 = pa.table({
    "region": pa.array(REGIONS, type=pa.string()),
    "order_count": pa.array([100, 80, 120, 90, 60], type=pa.int64()),
    "total_amount": pa.array([15000.0, 12000.0, 18000.0, 13500.0, 9000.0], type=pa.float64()),
})
write_to_table(table_agg, agg_data1)
print(f"  ✓ {agg_data1.num_rows} rows written")

# Commit 2: Incremental aggregates (будут суммированы при чтении)
print("  Commit 2: Insert incremental aggregates...")
agg_data2 = pa.table({
    "region": pa.array(REGIONS, type=pa.string()),
    "order_count": pa.array([25, 15, 30, 20, 10], type=pa.int64()),
    "total_amount": pa.array([3750.0, 2250.0, 4500.0, 3000.0, 1500.0], type=pa.float64()),
})
write_to_table(table_agg, agg_data2)
print(f"  ✓ {agg_data2.num_rows} rows written (will be aggregated on read)")

result_agg = read_table(table_agg)
print(f"\n  Итого строк (после агрегации): {result_agg.num_rows}")
print(f"  Regions: {result_agg.column('region').to_pylist()}")
print(f"  Order counts: {result_agg.column('order_count').to_pylist()}")
print(f"  Total amounts: {result_agg.column('total_amount').to_pylist()}")


# ═══════════════════════════════════════════════════════════════
# Summary
# ═══════════════════════════════════════════════════════════════

print(f"\n{'=' * 60}")
print("✅ Paimon-таблицы созданы")
print(f"{'=' * 60}")

for name in ["default.orders_pk", "default.orders_append", "default.orders_agg"]:
    t = catalog.get_table(name)
    data = read_table(t)
    print(f"\n  {name}:")
    print(f"    Rows: {data.num_rows:,}")
    print(f"    Columns: {data.column_names}")

# Показать структуру warehouse
print(f"\n  Warehouse: {WAREHOUSE_DIR}")
for root, dirs, files in os.walk(WAREHOUSE_DIR):
    level = root.replace(WAREHOUSE_DIR, "").count(os.sep)
    indent = "  " * (level + 1)
    if level < 3:
        print(f"  {indent}{os.path.basename(root)}/")
