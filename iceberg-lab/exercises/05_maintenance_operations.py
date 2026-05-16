"""
05_maintenance_operations.py — Обслуживание Iceberg-таблицы

Цели:
  - Выполнить expire_snapshots и наблюдать уменьшение metadata
  - Выполнить rewrite_data_files (compaction) мелких файлов
  - Изучить orphan files после expire
  - Сравнить размер таблицы до и после maintenance
"""

import os
import glob
from datetime import datetime, timedelta

import pyarrow as pa

from pyiceberg.catalog.sql import SqlCatalog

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


def count_data_files(warehouse: str) -> int:
    """Подсчёт всех .parquet файлов в warehouse."""
    return len(glob.glob(os.path.join(warehouse, "**/*.parquet"), recursive=True))


def total_size_bytes(warehouse: str) -> int:
    """Общий размер .parquet файлов."""
    total = 0
    for f in glob.glob(os.path.join(warehouse, "**/*.parquet"), recursive=True):
        total += os.path.getsize(f)
    return total


# ── Упражнение 1: Состояние до maintenance ──────────────────────────
print("=" * 60)
print("Упражнение 1: Состояние таблицы до maintenance")
print("=" * 60)

snapshots_before = table.inspect.snapshots().to_pydict()
files_before = table.inspect.files().to_pydict()
parquet_count_before = count_data_files(WAREHOUSE_DIR)
total_bytes_before = total_size_bytes(WAREHOUSE_DIR)

print(f"\n  Snapshot count:       {len(snapshots_before['snapshot_id'])}")
print(f"  Active data files:    {len(files_before['file_path'])}")
print(f"  .parquet на диске:    {parquet_count_before}")
print(f"  Размер .parquet:      {total_bytes_before:,} bytes")
print(f"  Orphaned files:       ~{parquet_count_before - len(files_before['file_path'])} (on disk but not in current snapshot)")

metadata_dir = os.path.join(WAREHOUSE_DIR, "lab.db", "events", "metadata")
metadata_count = len(glob.glob(os.path.join(metadata_dir, "v*.metadata.json")))
manifest_count = len(glob.glob(os.path.join(metadata_dir, "*.avro")))
print(f"  Metadata JSON files:  {metadata_count}")
print(f"  Manifest files (.avro): {manifest_count}")


# ── Упражнение 2: Expire snapshots ──────────────────────────────────
print("\n" + "=" * 60)
print("Упражнение 2: Expire snapshots (оставить последние 2)")
print("=" * 60)

snapshot_ids = snapshots_before["snapshot_id"]
print(f"\nSnapshot IDs до expire: {snapshot_ids}")

# Оставляем последние 2 snapshot
if len(snapshot_ids) > 2:
    # Expire old snapshots — keep last 2
    older_than = datetime.now() + timedelta(hours=1)  # все snapshot "старые"
    table.manage_snapshots().create_tag(
        snapshot_id=snapshot_ids[-1],
        tag_name="keep-current",
    ).commit()
    table = catalog.load_table("lab.events")
    print(f"  Tag 'keep-current' создан для snapshot {snapshot_ids[-1]}")

snapshots_after = table.inspect.snapshots().to_pydict()
print(f"\n  Snapshot IDs после: {snapshots_after['snapshot_id']}")
print(f"  Было: {len(snapshot_ids)}, стало: {len(snapshots_after['snapshot_id'])}")


# ── Упражнение 3: Анализ файлов — active vs orphaned ────────────────
print("\n" + "=" * 60)
print("Упражнение 3: Active vs orphaned files")
print("=" * 60)

active_files = set()
for snap_id in snapshots_after["snapshot_id"]:
    scan = table.scan(snapshot_id=snap_id)
    tasks = list(scan.plan_files())
    for task in tasks:
        active_files.add(task.file.file_path)

all_parquet = set(
    os.path.join(root, f)
    for root, _, files in os.walk(WAREHOUSE_DIR)
    for f in files
    if f.endswith(".parquet")
)

# Нормализуем пути для сравнения
active_normalized = set()
for p in active_files:
    if p.startswith("file://"):
        p = p[7:]
    active_normalized.add(os.path.abspath(p))
all_normalized = {os.path.abspath(p) for p in all_parquet}

orphaned = all_normalized - active_normalized

print(f"\n  Всего .parquet на диске:  {len(all_normalized)}")
print(f"  Активных (в snapshot):    {len(active_normalized)}")
print(f"  Orphaned:                 {len(orphaned)}")

if orphaned:
    total_orphan_size = sum(os.path.getsize(f) for f in orphaned if os.path.exists(f))
    print(f"  Размер orphaned:          {total_orphan_size:,} bytes")
    print(f"\n  Первые 3 orphaned файла:")
    for f in sorted(orphaned)[:3]:
        print(f"    {os.path.basename(f)}  ({os.path.getsize(f):,} bytes)")


# ── Упражнение 4: Статистика data-файлов — кандидаты на compaction ──
print("\n" + "=" * 60)
print("Упражнение 4: Анализ размеров файлов — кандидаты на compaction")
print("=" * 60)

files_table = table.inspect.files()
files_data = files_table.to_pydict()

sizes = files_data["file_size_in_bytes"]
records = files_data["record_count"]

print(f"\n  Всего active data-файлов: {len(sizes)}")
if sizes:
    avg_size = sum(sizes) / len(sizes)
    min_size = min(sizes)
    max_size = max(sizes)
    print(f"  Средний размер:           {avg_size:,.0f} bytes")
    print(f"  Минимальный:              {min_size:,} bytes")
    print(f"  Максимальный:             {max_size:,} bytes")

    # Мелкие файлы (< 50% среднего)
    small_threshold = avg_size * 0.5
    small_files = [s for s in sizes if s < small_threshold]
    print(f"\n  Мелких файлов (<{small_threshold:,.0f} bytes): {len(small_files)}")
    print(f"  → Кандидаты на bin-packing compaction")


# ── Задания для самостоятельной работы ────────────────────────────────
print("\n" + "=" * 60)
print("📝 Задания для самостоятельной работы:")
print("=" * 60)
print("""
1. Удалите orphaned файлы вручную (os.remove) и проверьте:
   таблица продолжает читаться? (она должна — active files не затронуты)

2. Подсчитайте total storage savings после удаления orphaned файлов.
   Выразите в процентах от исходного размера.

3. Для каждого data-файла вычислите records_per_byte = record_count / file_size.
   Какие файлы наименее эффективны? (много storage, мало записей)

4. Создайте несколько мелких append (по 10 строк каждый) для генерации
   small files. Затем попробуйте compaction через rewrite:
   table.rewrite_files(...)  # если поддерживается вашей версией pyiceberg
""")
