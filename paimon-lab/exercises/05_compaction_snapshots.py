"""
05_compaction_snapshots.py — Compaction, snapshot management и time travel в Paimon

Цели:
  - Понять, как compaction объединяет SST-файлы в LSM-tree
  - Управлять snapshot lifecycle (создание, удаление)
  - Использовать tags для именованных snapshot-ов
  - Выполнить time travel к предыдущему snapshot
"""

import json
import os
import random
import shutil
import time

import pyarrow as pa
from pypaimon import CatalogFactory, Schema

random.seed(42)

DATA_DIR = "/app/data"
WAREHOUSE_DIR = os.path.join(DATA_DIR, "warehouse")
TEST_WAREHOUSE = os.path.join(DATA_DIR, "test_compaction")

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


def count_data_files(table_dir: str) -> dict:
    """Считает data-файлы и их размеры."""
    files = []
    for root, _, filenames in os.walk(table_dir):
        if any(skip in root for skip in ["snapshot", "schema", "manifest"]):
            continue
        for f in filenames:
            fp = os.path.join(root, f)
            files.append(os.path.getsize(fp))
    return {"count": len(files), "total_size": sum(files)}


# ── Упражнение 1: Накопление SST-файлов без compaction ──────────────
print("=" * 60)
print("Упражнение 1: Накопление SST-файлов (множественные writes)")
print("=" * 60)
print("""
Каждый commit создаёт новые SST-файлы (sorted runs) в LSM-tree.
Без compaction файлы накапливаются, замедляя чтение.
""")

schema = Schema(
    pa_schema=pa.schema([
        ("key_id", pa.int64()),
        ("value", pa.string()),
        ("score", pa.float64()),
    ]),
    primary_keys=["key_id"],
    options={
        "bucket": "1",
        "merge-engine": "deduplicate",
        "num-sorted-run.compaction-trigger": "999",  # Отключаем auto-compaction
        "write-buffer-size": "64kb",
    },
)
catalog.create_table("test.no_compact", schema, False)
table = catalog.get_table("test.no_compact")
table_dir = os.path.join(TEST_WAREHOUSE, "test.db", "no_compact")

# 5 раундов записи
file_counts = []
for round_num in range(1, 6):
    data = pa.table({
        "key_id": pa.array(list(range(1, 51)), type=pa.int64()),
        "value": pa.array([f"round_{round_num}_val_{i}" for i in range(1, 51)], type=pa.string()),
        "score": pa.array([round(random.uniform(0, 100), 2) for _ in range(50)], type=pa.float64()),
    })
    write_to_table(table, data)

    stats = count_data_files(table_dir)
    file_counts.append(stats)
    print(f"\n  После commit {round_num}:")
    print(f"    Data files: {stats['count']}, Total size: {stats['total_size']:,} bytes")

# Верификация — данные корректны несмотря на множество файлов
result = read_table(table)
print(f"\n  Snapshot read: {result.num_rows} строк (должно быть 50, т.к. upsert)")


# ── Упражнение 2: Таблица с auto-compaction ──────────────────────────
print("\n" + "=" * 60)
print("Упражнение 2: Auto-compaction (сравнение)")
print("=" * 60)

compact_schema = Schema(
    pa_schema=pa.schema([
        ("key_id", pa.int64()),
        ("value", pa.string()),
        ("score", pa.float64()),
    ]),
    primary_keys=["key_id"],
    options={
        "bucket": "1",
        "merge-engine": "deduplicate",
        "num-sorted-run.compaction-trigger": "3",  # Compaction после 3 sorted runs
        "write-buffer-size": "64kb",
    },
)
catalog.create_table("test.with_compact", compact_schema, False)
table_compact = catalog.get_table("test.with_compact")
compact_dir = os.path.join(TEST_WAREHOUSE, "test.db", "with_compact")

for round_num in range(1, 6):
    data = pa.table({
        "key_id": pa.array(list(range(1, 51)), type=pa.int64()),
        "value": pa.array([f"round_{round_num}_val_{i}" for i in range(1, 51)], type=pa.string()),
        "score": pa.array([round(random.uniform(0, 100), 2) for _ in range(50)], type=pa.float64()),
    })
    write_to_table(table_compact, data)

    stats = count_data_files(compact_dir)
    print(f"\n  После commit {round_num} (auto-compact trigger=3):")
    print(f"    Data files: {stats['count']}, Total size: {stats['total_size']:,} bytes")

result_compact = read_table(table_compact)
print(f"\n  Snapshot read: {result_compact.num_rows} строк")


# ── Упражнение 3: Snapshot timeline ─────────────────────────────────
print("\n" + "=" * 60)
print("Упражнение 3: Snapshot timeline")
print("=" * 60)

# Используем таблицу из основного warehouse
main_catalog = CatalogFactory.create({
    "warehouse": f"file://{WAREHOUSE_DIR}",
})
pk_table = main_catalog.get_table("default.orders_pk")
pk_dir = os.path.join(WAREHOUSE_DIR, "default.db", "orders_pk")

snapshot_dir = os.path.join(pk_dir, "snapshot")
if os.path.exists(snapshot_dir):
    snapshots = sorted(os.listdir(snapshot_dir))
    print(f"\n  Snapshot-ов в orders_pk: {len(snapshots)}")

    for sf in snapshots:
        sf_path = os.path.join(snapshot_dir, sf)
        if os.path.isfile(sf_path):
            try:
                with open(sf_path) as f:
                    snap = json.load(f)
                commit_kind = snap.get("commitKind", "N/A")
                total = snap.get("totalRecordCount", "N/A")
                delta = snap.get("deltaRecordCount", "N/A")
                ts = snap.get("timeMillis", 0)
                print(f"\n    Snapshot {sf}:")
                print(f"      commitKind:       {commit_kind}")
                print(f"      totalRecordCount: {total}")
                print(f"      deltaRecordCount: {delta}")
                print(f"      timeMillis:       {ts}")
            except (json.JSONDecodeError, UnicodeDecodeError):
                print(f"    {sf}: (бинарный)")


# ── Упражнение 4: Time travel через snapshot ID ─────────────────────
print("\n" + "=" * 60)
print("Упражнение 4: Time travel (чтение предыдущих snapshot-ов)")
print("=" * 60)

try:
    from pypaimon.common.core_options import CoreOptions

    # Чтение snapshot 1 (первый insert)
    table_snap1 = pk_table.copy({CoreOptions.SCAN_SNAPSHOT_ID: "1"})
    rb = table_snap1.new_read_builder()
    tr = rb.new_read()
    splits = rb.new_scan().plan().splits()
    snap1_data = tr.to_arrow(splits)
    print(f"\n  Snapshot 1: {snap1_data.num_rows} строк")

    # Чтение текущего snapshot
    current = read_table(pk_table)
    print(f"  Current:    {current.num_rows} строк")

    print(f"\n  Разница: {current.num_rows - snap1_data.num_rows} строк между snapshot 1 и current")

except ImportError as e:
    print(f"\n  ⚠ Import error: {e}")
    print("  CoreOptions может быть недоступен в вашей версии pypaimon")
except Exception as e:
    print(f"\n  ⚠ Error: {e}")
    print("  Time travel API может отличаться")


# ── Упражнение 5: Tag management ────────────────────────────────────
print("\n" + "=" * 60)
print("Упражнение 5: Tags (именованные snapshot-ы)")
print("=" * 60)

tag_dir = os.path.join(pk_dir, "tag")
if os.path.exists(tag_dir):
    tags = os.listdir(tag_dir)
    print(f"\n  Существующих tag-ов: {len(tags)}")
    for t in sorted(tags):
        size = os.path.getsize(os.path.join(tag_dir, t))
        print(f"    🏷️  {t}  ({size:,} bytes)")
else:
    print("\n  Tag-ов пока нет.")
    print("  Tags создаются через Flink/Spark SQL: CALL sys.create_tag(...)")
    print("  Или через pypaimon tag API (если доступен в версии SDK)")

print("""
  Tags — это именованные указатели на snapshot.
  В отличие от snapshot (могут быть удалены при expiration),
  tags сохраняются до явного удаления.
  Используются для: release versioning, data quality gates, rollback points.
""")

# Cleanup
shutil.rmtree(TEST_WAREHOUSE, ignore_errors=True)


# ── Задания для самостоятельной работы ────────────────────────────────
print("\n" + "=" * 60)
print("📝 Задания для самостоятельной работы:")
print("=" * 60)
print("""
1. Измерьте скорость чтения с разным количеством SST-файлов.
   Запишите 100 commit-ов без compaction, затем с compaction.
   Как отличается время table_read.to_arrow(splits)?

2. Настройте snapshot.num-retained-min=2, snapshot.num-retained-max=5.
   Выполните 10 commit-ов. Сколько snapshot-ов останется?

3. Прочитайте manifest-файлы как Parquet. Какие data-файлы
   принадлежат какому snapshot? Как работает garbage collection?

4. Создайте сценарий rollback: запишите данные, создайте tag,
   запишите "плохие" данные, откатитесь к tag-у.
   Hint: tag → read_table → overwrite.
""")
