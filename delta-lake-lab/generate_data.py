"""
generate_data.py — Создаёт Delta-таблицу с несколькими версиями для упражнений.

Результат: data/orders/ — Delta-таблица с 5+ версиями:
  v0: Initial insert (1000 orders)
  v1: Append (200 new orders)
  v2: Update (change status of 50 orders)
  v3: Delete (remove 30 cancelled orders)
  v4: Append (300 orders with new region)

CDF включён для отслеживания изменений.
Партиционирование по region для data skipping.
"""

import os
import random
from datetime import datetime, timedelta

import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

random.seed(42)

DATA_DIR = "/app/data"
TABLE_PATH = os.path.join(DATA_DIR, "orders")
os.makedirs(DATA_DIR, exist_ok=True)


def generate_orders(start_id: int, count: int, regions: list[str] | None = None) -> pa.Table:
    """Генерирует batch заказов."""
    if regions is None:
        regions = ["eu-west", "eu-east", "us-east", "us-west", "ap-south"]
    statuses = ["pending", "confirmed", "shipped", "delivered", "cancelled"]

    base_date = datetime(2024, 1, 1)

    order_ids = list(range(start_id, start_id + count))
    order_regions = [random.choice(regions) for _ in range(count)]
    order_statuses = [random.choice(statuses) for _ in range(count)]
    amounts = [round(random.uniform(9.99, 499.99), 2) for _ in range(count)]
    dates = [(base_date + timedelta(days=random.randint(0, 180))).isoformat() for _ in range(count)]
    customer_ids = [random.randint(1000, 9999) for _ in range(count)]

    return pa.table({
        "order_id": pa.array(order_ids, type=pa.int64()),
        "region": pa.array(order_regions, type=pa.string()),
        "status": pa.array(order_statuses, type=pa.string()),
        "amount": pa.array(amounts, type=pa.float64()),
        "order_date": pa.array(dates, type=pa.string()),
        "customer_id": pa.array(customer_ids, type=pa.int64()),
    })


# --- Version 0: Initial insert ---
print("Version 0: Initial insert (1000 orders)...")
initial_data = generate_orders(start_id=1, count=1000)
write_deltalake(
    TABLE_PATH,
    initial_data,
    mode="overwrite",
    partition_by=["region"],
    configuration={"delta.enableChangeDataFeed": "true"},
)
print(f"  ✓ {initial_data.num_rows} rows written")

# --- Version 1: Append ---
print("Version 1: Append (200 new orders)...")
append_data = generate_orders(start_id=1001, count=200)
write_deltalake(TABLE_PATH, append_data, mode="append")
print(f"  ✓ {append_data.num_rows} rows appended")

# --- Version 2: Update (change status of 50 orders to 'returned') ---
print("Version 2: Update status of 50 orders...")
dt = DeltaTable(TABLE_PATH)
dt.update(
    predicate="order_id <= 50",
    updates={"status": "'returned'"},
)
print("  ✓ 50 orders updated to 'returned'")

# --- Version 3: Delete cancelled orders ---
print("Version 3: Delete cancelled orders...")
dt = DeltaTable(TABLE_PATH)
dt.delete(predicate="status = 'cancelled'")
print("  ✓ Cancelled orders deleted")

# --- Version 4: Append with new region ---
print("Version 4: Append (300 orders, new region 'sa-east')...")
new_region_data = generate_orders(start_id=1201, count=300, regions=["sa-east"])
write_deltalake(TABLE_PATH, new_region_data, mode="append")
print(f"  ✓ {new_region_data.num_rows} rows appended with region='sa-east'")

# --- Summary ---
dt = DeltaTable(TABLE_PATH)
print(f"\n✅ Delta table created at {TABLE_PATH}")
print(f"   Versions: 0–{dt.version()}")
print(f"   Current rows: {dt.to_pyarrow_table().num_rows:,}")
print(f"   Partitions: {dt.metadata().partition_columns}")
print(f"   Files: {len(dt.files())}")
