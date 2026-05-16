"""
03_changelog_reading.py — Changelog producer modes в Paimon

Цели:
  - Понять разницу между changelog producer modes: none, input, lookup, full-compaction
  - Прочитать changelog stream из primary-key таблицы
  - Увидеть _row_kind column (+I, -U, +U, -D) в changelog
  - Сравнить результаты чтения в snapshot mode vs changelog mode
"""

import os
import shutil

import pyarrow as pa
from pypaimon import CatalogFactory, Schema

DATA_DIR = "/app/data"
WAREHOUSE_DIR = os.path.join(DATA_DIR, "warehouse")
TEST_WAREHOUSE = os.path.join(DATA_DIR, "test_changelog")

# Очистка
if os.path.exists(TEST_WAREHOUSE):
    shutil.rmtree(TEST_WAREHOUSE)

catalog = CatalogFactory.create({
    "warehouse": f"file://{TEST_WAREHOUSE}",
})
catalog.create_database("test", False)


def write_to_table(table, data: pa.Table) -> None:
    """Записывает данные (two-phase commit)."""
    wb = table.new_batch_write_builder()
    tw = wb.new_write()
    tc = wb.new_commit()
    tw.write_arrow(data)
    tc.commit(tw.prepare_commit())
    tw.close()
    tc.close()


def read_table(table) -> pa.Table:
    """Читает все данные (snapshot mode)."""
    rb = table.new_read_builder()
    tr = rb.new_read()
    splits = rb.new_scan().plan().splits()
    return tr.to_arrow(splits)


# ── Упражнение 1: Таблица с changelog-producer=input ────────────────
print("=" * 60)
print("Упражнение 1: Changelog producer = input")
print("=" * 60)
print("""
Input mode: changelog записывается из входных данных.
Подходит для источников, которые уже генерируют CDC-события
(Debezium, Flink CDC). Самый лёгкий по overhead.
""")

input_schema = Schema(
    pa_schema=pa.schema([
        ("order_id", pa.int64()),
        ("status", pa.string()),
        ("amount", pa.float64()),
    ]),
    primary_keys=["order_id"],
    options={
        "bucket": "1",
        "changelog-producer": "input",
    },
)
catalog.create_table("test.orders_input", input_schema, False)
table_input = catalog.get_table("test.orders_input")

# Commit 1: Insert
print("\n  Commit 1: Insert 5 orders...")
data1 = pa.table({
    "order_id": pa.array([1, 2, 3, 4, 5], type=pa.int64()),
    "status": pa.array(["pending"] * 5, type=pa.string()),
    "amount": pa.array([100.0, 200.0, 300.0, 400.0, 500.0], type=pa.float64()),
})
write_to_table(table_input, data1)
print("  ✓ 5 rows inserted")

# Commit 2: Upsert (обновляем 2 записи)
print("  Commit 2: Upsert 2 orders (status → shipped)...")
data2 = pa.table({
    "order_id": pa.array([1, 3], type=pa.int64()),
    "status": pa.array(["shipped", "shipped"], type=pa.string()),
    "amount": pa.array([100.0, 300.0], type=pa.float64()),
})
write_to_table(table_input, data2)
print("  ✓ 2 rows upserted")

# Snapshot read
result = read_table(table_input)
print(f"\n  Snapshot read ({result.num_rows} rows):")
for i in range(result.num_rows):
    print(f"    order_id={result.column('order_id')[i].as_py()}  "
          f"status={result.column('status')[i].as_py()}  "
          f"amount={result.column('amount')[i].as_py()}")


# ── Упражнение 2: Snapshot comparison ───────────────────────────────
print("\n" + "=" * 60)
print("Упражнение 2: Snapshot metadata для changelog analysis")
print("=" * 60)

import json

table_dir = os.path.join(TEST_WAREHOUSE, "test.db", "orders_input")
snapshot_dir = os.path.join(table_dir, "snapshot")

if os.path.exists(snapshot_dir):
    snapshots = sorted(os.listdir(snapshot_dir))
    print(f"\n  Snapshot-ов: {len(snapshots)}")

    for sf in snapshots:
        sf_path = os.path.join(snapshot_dir, sf)
        if os.path.isfile(sf_path):
            try:
                with open(sf_path) as f:
                    snap = json.load(f)
                print(f"\n  Snapshot {sf}:")
                print(f"    id:               {snap.get('id', 'N/A')}")
                print(f"    commitKind:       {snap.get('commitKind', 'N/A')}")
                print(f"    totalRecordCount: {snap.get('totalRecordCount', 'N/A')}")
                print(f"    deltaRecordCount: {snap.get('deltaRecordCount', 'N/A')}")
                print(f"    changelogRecordCount: {snap.get('changelogRecordCount', 'N/A')}")
                print(f"    timeMillis:       {snap.get('timeMillis', 'N/A')}")
            except (json.JSONDecodeError, UnicodeDecodeError):
                print(f"  {sf}: (бинарный формат)")
else:
    print("  Snapshot директория не найдена")


# ── Упражнение 3: Таблица с changelog-producer=none ──────────────────
print("\n" + "=" * 60)
print("Упражнение 3: Changelog producer = none (сравнение)")
print("=" * 60)
print("""
None mode: changelog НЕ записывается. Только snapshot reads доступны.
Самый быстрый вариант записи, но невозможен streaming read.
""")

none_schema = Schema(
    pa_schema=pa.schema([
        ("order_id", pa.int64()),
        ("status", pa.string()),
        ("amount", pa.float64()),
    ]),
    primary_keys=["order_id"],
    options={
        "bucket": "1",
        "changelog-producer": "none",
    },
)
catalog.create_table("test.orders_none", none_schema, False)
table_none = catalog.get_table("test.orders_none")

write_to_table(table_none, data1)
write_to_table(table_none, data2)

result_none = read_table(table_none)
print(f"\n  Snapshot read (none mode): {result_none.num_rows} rows")

# Сравнение структуры файлов
for name in ["orders_input", "orders_none"]:
    table_path = os.path.join(TEST_WAREHOUSE, "test.db", name)
    changelog_files = []
    data_files = []
    for root, _, files in os.walk(table_path):
        if "snapshot" in root or "schema" in root:
            continue
        for f in files:
            fp = os.path.join(root, f)
            size = os.path.getsize(fp)
            if "changelog" in root.lower() or "changelog" in f.lower():
                changelog_files.append(size)
            elif "manifest" not in root:
                data_files.append(size)

    print(f"\n  {name}:")
    print(f"    Data files: {len(data_files)}, total: {sum(data_files):,} bytes")
    print(f"    Changelog files: {len(changelog_files)}, total: {sum(changelog_files):,} bytes")


# ── Упражнение 4: Incremental read между snapshot-ами ───────────────
print("\n" + "=" * 60)
print("Упражнение 4: Incremental read (delta между snapshot-ами)")
print("=" * 60)

try:
    from pypaimon.common.core_options import CoreOptions
    from pypaimon.snapshot.snapshot_manager import SnapshotManager

    sm = SnapshotManager(table_input)
    snap1 = sm.get_snapshot_by_id(1)
    snap2 = sm.get_snapshot_by_id(2)

    print(f"\n  Snapshot 1 time: {snap1.time_millis}")
    print(f"  Snapshot 2 time: {snap2.time_millis}")

    # Incremental read between timestamps
    table_inc = table_input.copy({
        CoreOptions.INCREMENTAL_BETWEEN_TIMESTAMP: f"{snap1.time_millis},{snap2.time_millis}",
    })
    rb = table_inc.new_read_builder()
    tr = rb.new_read()
    splits = rb.new_scan().plan().splits()
    inc_result = tr.to_arrow(splits)

    print(f"\n  Incremental result ({inc_result.num_rows} rows):")
    for col in inc_result.column_names:
        print(f"    {col}: {inc_result.column(col).to_pylist()}")

except ImportError as e:
    print(f"\n  ⚠ Import error: {e}")
    print("  Incremental read API может отличаться в вашей версии pypaimon")
except Exception as e:
    print(f"\n  ⚠ Error: {e}")
    print("  Incremental read между snapshot-ами может требовать другой API-версии")

# Cleanup
shutil.rmtree(TEST_WAREHOUSE, ignore_errors=True)


# ── Задания для самостоятельной работы ────────────────────────────────
print("\n" + "=" * 60)
print("📝 Задания для самостоятельной работы:")
print("=" * 60)
print("""
1. Создайте таблицу с changelog-producer=lookup. Сравните количество
   файлов в changelog директории с input mode.

2. Создайте таблицу с changelog-producer=full-compaction.
   Выполните несколько upsert-ов и запустите compaction.
   Когда появляются changelog файлы?

3. Прочитайте data-файлы (SST) напрямую через PyArrow.
   Есть ли в них _row_kind column? Что означают значения 0/1/2/3?

4. Измерьте overhead записи с разными changelog modes:
   запишите 10000 строк в каждую и сравните размеры директорий.
""")
