"""
generate_data.py — Создаёт Iceberg-таблицу с несколькими snapshot для упражнений.

Используется pyiceberg с SQLite catalog (локальный, без внешних сервисов).

Результат: data/warehouse/events — Iceberg-таблица с 5+ snapshot:
  S1: Initial insert (1000 events)
  S2: Append (300 events)
  S3: Schema evolution — добавление колонки priority
  S4: Overwrite partition (перезапись одного дня)
  S5: Delete (удаление старых записей)

Партиционирование: day(event_ts) — hidden partitioning.
"""

import os
import random
import shutil
from datetime import datetime, timedelta

import pyarrow as pa

from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.schema import Schema
from pyiceberg.types import (
    NestedField,
    LongType,
    StringType,
    DoubleType,
    TimestampType,
)
from pyiceberg.partitioning import PartitionSpec, PartitionField
from pyiceberg.transforms import DayTransform

random.seed(42)

DATA_DIR = "/app/data"
WAREHOUSE_DIR = os.path.join(DATA_DIR, "warehouse")
CATALOG_DB = os.path.join(DATA_DIR, "catalog.db")

# Очистка предыдущих данных
for path in [WAREHOUSE_DIR, CATALOG_DB]:
    if os.path.exists(path):
        if os.path.isdir(path):
            shutil.rmtree(path)
        else:
            os.remove(path)

os.makedirs(WAREHOUSE_DIR, exist_ok=True)


def generate_events(start_id: int, count: int, days_range: tuple[int, int] = (0, 90)) -> pa.Table:
    """Генерирует batch событий."""
    categories = ["click", "purchase", "view", "signup", "logout"]
    regions = ["eu-west", "eu-east", "us-east", "us-west", "ap-south"]
    base_date = datetime(2024, 1, 1)

    event_ids = list(range(start_id, start_id + count))
    event_categories = [random.choice(categories) for _ in range(count)]
    event_regions = [random.choice(regions) for _ in range(count)]
    amounts = [round(random.uniform(0.5, 200.0), 2) for _ in range(count)]
    timestamps = [
        base_date + timedelta(days=random.randint(*days_range), hours=random.randint(0, 23), minutes=random.randint(0, 59))
        for _ in range(count)
    ]
    user_ids = [random.randint(1000, 9999) for _ in range(count)]

    return pa.table({
        "event_id": pa.array(event_ids, type=pa.int64()),
        "category": pa.array(event_categories, type=pa.string()),
        "region": pa.array(event_regions, type=pa.string()),
        "amount": pa.array(amounts, type=pa.float64()),
        "event_ts": pa.array(timestamps, type=pa.timestamp("us")),
        "user_id": pa.array(user_ids, type=pa.int64()),
    })


# --- Инициализация каталога ---
print("Инициализация SQLite catalog...")
catalog = SqlCatalog(
    "lab_catalog",
    **{
        "uri": f"sqlite:///{CATALOG_DB}",
        "warehouse": f"file://{WAREHOUSE_DIR}",
    },
)
catalog.create_namespace_if_not_exists("lab")

# --- Схема и partition spec ---
schema = Schema(
    NestedField(field_id=1, name="event_id", field_type=LongType(), required=True),
    NestedField(field_id=2, name="category", field_type=StringType(), required=True),
    NestedField(field_id=3, name="region", field_type=StringType(), required=True),
    NestedField(field_id=4, name="amount", field_type=DoubleType(), required=True),
    NestedField(field_id=5, name="event_ts", field_type=TimestampType(), required=True),
    NestedField(field_id=6, name="user_id", field_type=LongType(), required=True),
)

partition_spec = PartitionSpec(
    PartitionField(source_id=5, field_id=1000, transform=DayTransform(), name="event_ts_day")
)

# --- Создание таблицы ---
print("Создание таблицы lab.events...")
table = catalog.create_table(
    identifier="lab.events",
    schema=schema,
    partition_spec=partition_spec,
)

# --- Snapshot 1: Initial insert (1000 events) ---
print("\nSnapshot 1: Initial insert (1000 events)...")
initial_data = generate_events(start_id=1, count=1000, days_range=(0, 90))
table.append(initial_data)
table = catalog.load_table("lab.events")  # refresh
print(f"  ✓ {initial_data.num_rows} rows, snapshot: {table.current_snapshot().snapshot_id}")

# --- Snapshot 2: Append (300 events, days 60–120) ---
print("\nSnapshot 2: Append (300 events, days 60–120)...")
append_data = generate_events(start_id=1001, count=300, days_range=(60, 120))
table.append(append_data)
table = catalog.load_table("lab.events")
print(f"  ✓ {append_data.num_rows} rows appended, snapshot: {table.current_snapshot().snapshot_id}")

# --- Snapshot 3: Schema evolution — добавление колонки priority ---
print("\nSnapshot 3: Schema evolution — добавление колонки priority...")
with table.update_schema() as update:
    update.add_column("priority", StringType(), doc="Event priority level (low/medium/high)")
table = catalog.load_table("lab.events")
print(f"  ✓ Column 'priority' added, schema fields: {[f.name for f in table.schema().fields]}")

# Append с новой колонкой
priority_data_base = generate_events(start_id=1301, count=200, days_range=(90, 120))
priorities = [random.choice(["low", "medium", "high"]) for _ in range(200)]
priority_data = priority_data_base.append_column("priority", pa.array(priorities, type=pa.string()))
table.append(priority_data)
table = catalog.load_table("lab.events")
print(f"  ✓ {priority_data.num_rows} rows with priority, snapshot: {table.current_snapshot().snapshot_id}")

# --- Snapshot 5: Delete old events (before day 30) ---
print("\nSnapshot 5: Overwrite — удаление старых данных (rewrite без cancelled)...")
# Читаем все данные, фильтруем, перезаписываем
scan = table.scan()
all_data = scan.to_arrow()
cutoff = datetime(2024, 1, 31)
mask = pa.compute.greater_equal(all_data.column("event_ts"), pa.scalar(cutoff, type=pa.timestamp("us")))
filtered = all_data.filter(mask)
table.overwrite(filtered)
table = catalog.load_table("lab.events")
print(f"  ✓ Overwrite: {all_data.num_rows} → {filtered.num_rows} rows, snapshot: {table.current_snapshot().snapshot_id}")


# --- Summary ---
print(f"\n{'=' * 60}")
print("✅ Iceberg-таблица создана")
print(f"{'=' * 60}")
print(f"  Catalog DB:    {CATALOG_DB}")
print(f"  Warehouse:     {WAREHOUSE_DIR}")
print(f"  Table:         lab.events")

snapshots = list(table.inspect.snapshots().to_pydict()["committed_at"])
print(f"  Snapshots:     {len(snapshots)}")
scan = table.scan()
current_data = scan.to_arrow()
print(f"  Current rows:  {current_data.num_rows:,}")
print(f"  Schema fields: {[f.name for f in table.schema().fields]}")
print(f"  Partition:     day(event_ts)")
print(f"  Data files:    {len(table.inspect.files().to_pydict()['file_path'])}")
