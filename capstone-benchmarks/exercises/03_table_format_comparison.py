"""
Упражнение 3: Сравнение табличных форматов (Table Format Comparison)
=====================================================================

Цель: Записать одни и те же данные в Delta Lake и Apache Iceberg,
сравнить метаданные, time travel, schema evolution и overhead.

Сценарии:
  1. Initial write — создание таблицы из orders (800K строк)
  2. Append — добавление 50K новых строк (инкрементная загрузка)
  3. Time travel — чтение предыдущей версии после append
  4. Schema evolution — добавление нового столбца
  5. Metadata overhead — размер метаданных vs данных

Зависимости: deltalake, pyiceberg[sql-sqlite,pyarrow]

Запуск: python exercises/03_table_format_comparison.py
"""

import os
import time
import json
import random
import shutil

import pyarrow as pa
import pyarrow.feather as feather
from deltalake import DeltaTable, write_deltalake

from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.schema import Schema
from pyiceberg.types import (
    LongType, IntegerType, DoubleType, StringType, NestedField
)

random.seed(42)

DATA_DIR = "/app/data/table_format_comparison"
RESULTS_DIR = "/app/data/scan_results"
os.makedirs(DATA_DIR, exist_ok=True)
os.makedirs(RESULTS_DIR, exist_ok=True)

# Загрузка исходных данных
SOURCE = "/app/data/orders.arrow"
orders = feather.read_table(SOURCE)
print(f"Загружено: {orders.num_rows:,} строк\n")

# Данные для append: 50K новых заказов
N_APPEND = 50_000
append_table = pa.table({
    "order_id":    pa.array(list(range(900_001, 900_001 + N_APPEND)), type=pa.int64()),
    "customer_id": pa.array([random.randint(1, 100_000) for _ in range(N_APPEND)], type=pa.int64()),
    "product_id":  pa.array([random.randint(1, 50_000) for _ in range(N_APPEND)], type=pa.int64()),
    "quantity":    pa.array([random.randint(1, 15) for _ in range(N_APPEND)], type=pa.int32()),
    "price":       pa.array([round(random.lognormvariate(3.0, 1.0), 2) for _ in range(N_APPEND)], type=pa.float64()),
    "discount":    pa.array([round(random.uniform(0.05, 0.3), 4) if random.random() < 0.4 else None
                             for _ in range(N_APPEND)], type=pa.float64()),
    "total":       pa.array([round(random.uniform(10, 5000), 2) for _ in range(N_APPEND)], type=pa.float64()),
    "status":      pa.array(random.choices(["completed", "shipped", "processing"], k=N_APPEND), type=pa.string()),
    "region":      pa.array(random.choices(["us-east", "eu-west", "ap-south"], k=N_APPEND), type=pa.string()),
    "order_date":  pa.array([1720000000 + random.randint(0, 86400 * 30) for _ in range(N_APPEND)], type=pa.int64()),
    "ship_date":   pa.array([1720500000 + random.randint(0, 86400 * 14) if random.random() < 0.7 else None
                             for _ in range(N_APPEND)], type=pa.int64()),
})

delta_results = {}
iceberg_results = {}


# ═══════════════════════════════════════════════════════════════
# DELTA LAKE
# ═══════════════════════════════════════════════════════════════

print("=" * 70)
print("DELTA LAKE — запись, append, time travel")
print("=" * 70)

delta_path = os.path.join(DATA_DIR, "orders_delta")
if os.path.exists(delta_path):
    shutil.rmtree(delta_path)

# 1. Initial write
start = time.perf_counter()
write_deltalake(delta_path, orders, mode="overwrite")
delta_results["initial_write"] = time.perf_counter() - start
dt = DeltaTable(delta_path)
print(f"  Initial write:  {delta_results['initial_write']:.3f}s | version {dt.version()}")

# 2. Append
start = time.perf_counter()
write_deltalake(delta_path, append_table, mode="append")
delta_results["append"] = time.perf_counter() - start
dt = DeltaTable(delta_path)
print(f"  Append 50K:     {delta_results['append']:.3f}s | version {dt.version()}")
print(f"  Total rows:     {len(dt.to_pyarrow_table()):,}")

# 3. Time travel — читаем version 0 (до append)
start = time.perf_counter()
dt_v0 = DeltaTable(delta_path, version=0)
rows_v0 = len(dt_v0.to_pyarrow_table())
delta_results["time_travel"] = time.perf_counter() - start
print(f"  Time travel v0: {delta_results['time_travel']:.3f}s | {rows_v0:,} строк")

# 4. Metadata size
delta_log_size = sum(os.path.getsize(os.path.join(dp, fn))
                     for dp, _, fns in os.walk(os.path.join(delta_path, "_delta_log"))
                     for fn in fns)
delta_total_size = sum(os.path.getsize(os.path.join(dp, fn))
                       for dp, _, fns in os.walk(delta_path)
                       for fn in fns)
delta_data_size = delta_total_size - delta_log_size
delta_results["metadata_bytes"] = delta_log_size
delta_results["data_bytes"] = delta_data_size
print(f"  Metadata (_delta_log): {delta_log_size / 1024:.1f} KB")
print(f"  Data (parquet files):  {delta_data_size / (1024*1024):.2f} MB")
print(f"  Overhead ratio:        {delta_log_size / max(delta_data_size, 1) * 100:.3f}%")


# ═══════════════════════════════════════════════════════════════
# APACHE ICEBERG (via pyiceberg + SQLite catalog)
# ═══════════════════════════════════════════════════════════════

print(f"\n{'=' * 70}")
print("APACHE ICEBERG — запись, append, time travel")
print("=" * 70)

iceberg_warehouse = os.path.join(DATA_DIR, "iceberg_warehouse")
if os.path.exists(iceberg_warehouse):
    shutil.rmtree(iceberg_warehouse)
os.makedirs(iceberg_warehouse, exist_ok=True)

catalog_db = os.path.join(DATA_DIR, "iceberg_catalog.db")
if os.path.exists(catalog_db):
    os.remove(catalog_db)

catalog = SqlCatalog(
    "capstone",
    **{
        "uri": f"sqlite:///{catalog_db}",
        "warehouse": iceberg_warehouse,
    },
)

catalog.create_namespace_if_not_exists("benchmark")

# Iceberg schema (без nullable для простоты — pyiceberg strict mode)
iceberg_schema = Schema(
    NestedField(1, "order_id", LongType(), required=True),
    NestedField(2, "customer_id", LongType(), required=True),
    NestedField(3, "product_id", LongType(), required=True),
    NestedField(4, "quantity", IntegerType(), required=True),
    NestedField(5, "price", DoubleType(), required=True),
    NestedField(6, "total", DoubleType(), required=True),
    NestedField(7, "status", StringType(), required=True),
    NestedField(8, "region", StringType(), required=True),
    NestedField(9, "order_date", LongType(), required=True),
)

# Подготовка данных без nullable колонок для Iceberg
iceberg_cols = ["order_id", "customer_id", "product_id", "quantity",
                "price", "total", "status", "region", "order_date"]
orders_iceberg = orders.select(iceberg_cols)
append_iceberg = append_table.select(iceberg_cols)

# TODO: Исследуйте, как pyiceberg обрабатывает nullable колонки.
#       Можно ли добавить discount (optional=True)?

# 1. Initial write
table = catalog.create_table("benchmark.orders", schema=iceberg_schema)

start = time.perf_counter()
table.append(orders_iceberg)
iceberg_results["initial_write"] = time.perf_counter() - start
table = catalog.load_table("benchmark.orders")
print(f"  Initial write:  {iceberg_results['initial_write']:.3f}s")

# 2. Append
start = time.perf_counter()
table.append(append_iceberg)
iceberg_results["append"] = time.perf_counter() - start
table = catalog.load_table("benchmark.orders")
current_snapshot = table.current_snapshot()
print(f"  Append 50K:     {iceberg_results['append']:.3f}s | snapshot {current_snapshot.snapshot_id}")

# 3. Time travel — через snapshot history
snapshots = list(table.history())
if len(snapshots) >= 2:
    first_snapshot_id = snapshots[0].snapshot_id
    start = time.perf_counter()
    scan = table.scan(snapshot_id=first_snapshot_id)
    rows = scan.to_arrow().num_rows
    iceberg_results["time_travel"] = time.perf_counter() - start
    print(f"  Time travel:    {iceberg_results['time_travel']:.3f}s | {rows:,} строк (snapshot {first_snapshot_id})")
else:
    iceberg_results["time_travel"] = 0
    print(f"  Time travel:    skipped (only {len(snapshots)} snapshot)")

# 4. Metadata size
iceberg_meta_size = 0
iceberg_data_size = 0
for dp, _, fns in os.walk(iceberg_warehouse):
    for fn in fns:
        fpath = os.path.join(dp, fn)
        fsize = os.path.getsize(fpath)
        if fn.endswith(".parquet"):
            iceberg_data_size += fsize
        else:
            iceberg_meta_size += fsize

# SQLite catalog size
catalog_size = os.path.getsize(catalog_db)
iceberg_meta_size += catalog_size

iceberg_results["metadata_bytes"] = iceberg_meta_size
iceberg_results["data_bytes"] = iceberg_data_size
print(f"  Metadata (manifests + catalog): {iceberg_meta_size / 1024:.1f} KB")
print(f"  Data (parquet files):           {iceberg_data_size / (1024*1024):.2f} MB")
print(f"  Overhead ratio:                 {iceberg_meta_size / max(iceberg_data_size, 1) * 100:.3f}%")


# ═══════════════════════════════════════════════════════════════
# Сравнительная таблица
# ═══════════════════════════════════════════════════════════════

print(f"\n{'=' * 70}")
print("СРАВНЕНИЕ: Delta Lake vs Iceberg")
print("=" * 70)
print(f"  {'Метрика':30s} | {'Delta Lake':>15s} | {'Iceberg':>15s}")
print(f"  {'-'*30}-+-{'-'*15}-+-{'-'*15}")
print(f"  {'Initial write (s)':30s} | {delta_results['initial_write']:>13.3f}s | {iceberg_results['initial_write']:>13.3f}s")
print(f"  {'Append 50K (s)':30s} | {delta_results['append']:>13.3f}s | {iceberg_results['append']:>13.3f}s")
print(f"  {'Time travel (s)':30s} | {delta_results['time_travel']:>13.3f}s | {iceberg_results['time_travel']:>13.3f}s")
print(f"  {'Metadata size (KB)':30s} | {delta_results['metadata_bytes']/1024:>13.1f} | {iceberg_results['metadata_bytes']/1024:>13.1f}")
print(f"  {'Data size (MB)':30s} | {delta_results['data_bytes']/(1024*1024):>13.2f} | {iceberg_results['data_bytes']/(1024*1024):>13.2f}")

# TODO: Добавьте schema evolution: новый столбец 'priority' (string).
#       Сравните, как Delta Lake и Iceberg обрабатывают добавление колонки.
#       Delta: ALTER TABLE ADD COLUMN vs Iceberg: table.update_schema().add_column()

# TODO: Попробуйте удалить строки с status='cancelled' в обоих форматах.
#       Какой формат поддерживает row-level deletes нативно?

# Сохраняем результаты
results = {
    "delta_lake": delta_results,
    "iceberg": iceberg_results,
}
results_path = os.path.join(RESULTS_DIR, "table_format_comparison.json")
with open(results_path, "w") as f:
    json.dump(results, f, indent=2, default=str)

print(f"\n✅ Результаты сохранены: {results_path}")
