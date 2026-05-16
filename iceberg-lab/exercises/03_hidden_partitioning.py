"""
03_hidden_partitioning.py — Hidden partitioning в Iceberg

Цели:
  - Понять partition spec с transform day(event_ts)
  - Выполнить запросы с WHERE по event_ts и наблюдать partition pruning
  - Сравнить количество просканированных файлов с и без фильтра
  - Изучить partition values в manifest entries
"""

import os
from datetime import datetime

import pyarrow as pa
import pyarrow.compute as pc

from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.expressions import (
    GreaterThanOrEqual,
    LessThan,
    And,
    EqualTo,
)

DATA_DIR = "/app/data"
CATALOG_DB = os.path.join(DATA_DIR, "catalog.db")
WAREHOUSE_DIR = os.path.join(DATA_DIR, "warehouse")

catalog = SqlCatalog(
    "lab_catalog",
    **{
        "uri": f"sqlite:///{CATALOG_DB}",
        "warehouse": f"file://{WAREHOUSE_DIR}",
    },
)
table = catalog.load_table("lab.events")


# ── Упражнение 1: Partition spec ────────────────────────────────────
print("=" * 60)
print("Упражнение 1: Partition spec таблицы")
print("=" * 60)

spec = table.spec()
print(f"\nPartition spec ID: {spec.spec_id}")
print(f"Partition fields:")
for field in spec.fields:
    print(f"  name:      {field.name}")
    print(f"  source_id: {field.source_id}")
    print(f"  field_id:  {field.field_id}")
    print(f"  transform: {field.transform}")
    # Находим source column name
    source_col = table.schema().find_field(field.source_id)
    print(f"  source:    {source_col.name} ({source_col.field_type})")


# ── Упражнение 2: Scan без фильтра vs с фильтром ────────────────────
print("\n" + "=" * 60)
print("Упражнение 2: Partition pruning — сравнение планов scan")
print("=" * 60)

# Full scan — все файлы
full_scan = table.scan()
full_tasks = list(full_scan.plan_files())
full_data = full_scan.to_arrow()

print(f"\n  Full scan (без фильтра):")
print(f"    Файлов для чтения: {len(full_tasks)}")
print(f"    Строк:             {full_data.num_rows:,}")

# Filtered scan — один день
target_date = datetime(2024, 3, 15)
next_date = datetime(2024, 3, 16)

row_filter = And(
    GreaterThanOrEqual("event_ts", target_date),
    LessThan("event_ts", next_date),
)
filtered_scan = table.scan(row_filter=row_filter)
filtered_tasks = list(filtered_scan.plan_files())
filtered_data = filtered_scan.to_arrow()

print(f"\n  Filtered scan (event_ts = 2024-03-15):")
print(f"    Файлов для чтения: {len(filtered_tasks)}")
print(f"    Строк:             {filtered_data.num_rows:,}")
print(f"    Pruning:           {len(full_tasks) - len(filtered_tasks)} файлов отсечено")


# ── Упражнение 3: Partition values в data-файлах ─────────────────────
print("\n" + "=" * 60)
print("Упражнение 3: Partition values — какие дни покрывает каждый файл")
print("=" * 60)

files = table.inspect.files()
files_data = files.to_pydict()

print(f"\nВсего data-файлов: {len(files_data['file_path'])}")
print("\nПервые 10 файлов с partition values:")

for i in range(min(10, len(files_data["file_path"]))):
    path = os.path.basename(files_data["file_path"][i])
    records = files_data["record_count"][i]
    partition = files_data.get("partition", [{}])
    part_val = partition[i] if i < len(partition) else "N/A"
    print(f"  {path[:40]}...  records={records:>5,}  partition={part_val}")


# ── Упражнение 4: Region filter — column-level pruning ───────────────
print("\n" + "=" * 60)
print("Упражнение 4: Region filter — file-level pruning через column stats")
print("=" * 60)

# Фильтр по region (не partition колонка — pruning через column stats)
region_filter = EqualTo("region", "ap-south")
region_scan = table.scan(row_filter=region_filter)
region_tasks = list(region_scan.plan_files())
region_data = region_scan.to_arrow()

print(f"\n  Scan с region = 'ap-south':")
print(f"    Файлов для чтения: {len(region_tasks)}")
print(f"    Строк:             {region_data.num_rows:,}")
print(f"    vs full scan:      {len(full_tasks)} файлов")
print(f"\n  Примечание: region — не partition колонка.")
print(f"  Pruning через lower_bounds/upper_bounds в manifest files.")


# ── Задания для самостоятельной работы ────────────────────────────────
print("\n" + "=" * 60)
print("📝 Задания для самостоятельной работы:")
print("=" * 60)
print("""
1. Выполните scan с фильтром по диапазону дат (неделя: 2024-03-01 — 2024-03-07).
   Сколько файлов задействовано? Сравните с full scan.

2. Подсчитайте количество уникальных partition days в таблице.
   Hint: inspect.partitions() или group by day(event_ts).

3. Комбинированный фильтр: region = 'eu-west' AND event_ts >= '2024-03-01'.
   Работает ли pruning по обоим условиям одновременно?

4. Проверьте: если создать scan с column selection (только event_id, amount),
   уменьшается ли количество читаемых файлов? Или только объём данных?
""")
