"""
01_inspect_metadata.py — Инспекция метаданных Iceberg-таблицы

Цели:
  - Понять трёхуровневую иерархию: metadata file → manifest list → manifest file
  - Прочитать metadata JSON и изучить его структуру
  - Исследовать manifest list и manifest files через pyiceberg API
  - Изучить per-file statistics (lower_bounds, upper_bounds, null_count)
"""

import json
import os
import glob

from pyiceberg.catalog.sql import SqlCatalog

DATA_DIR = "/app/data"
CATALOG_DB = os.path.join(DATA_DIR, "catalog.db")
WAREHOUSE_DIR = os.path.join(DATA_DIR, "warehouse")

# --- Подключение к каталогу ---
catalog = SqlCatalog(
    "lab_catalog",
    **{
        "uri": f"sqlite:///{CATALOG_DB}",
        "warehouse": f"file://{WAREHOUSE_DIR}",
    },
)
table = catalog.load_table("lab.events")


# ── Упражнение 1: Metadata file JSON ──────────────────────────────────
print("=" * 60)
print("Упражнение 1: Чтение metadata file")
print("=" * 60)

# Находим metadata-файлы на диске
metadata_dir = os.path.join(WAREHOUSE_DIR, "lab.db", "events", "metadata")
metadata_files = sorted(glob.glob(os.path.join(metadata_dir, "v*.metadata.json")))
print(f"\nМетаданные: {metadata_dir}")
print(f"Найдено metadata files: {len(metadata_files)}")

# Читаем последний metadata file
latest_metadata_path = metadata_files[-1]
print(f"\nПоследний: {os.path.basename(latest_metadata_path)}")

with open(latest_metadata_path) as f:
    metadata = json.load(f)

print(f"\n  format-version:      {metadata.get('format-version')}")
print(f"  table-uuid:          {metadata.get('table-uuid')}")
print(f"  location:            {metadata.get('location')}")
print(f"  last-updated-ms:     {metadata.get('last-updated-ms')}")
print(f"  last-column-id:      {metadata.get('last-column-id')}")
print(f"  current-schema-id:   {metadata.get('current-schema-id')}")
print(f"  default-spec-id:     {metadata.get('default-spec-id')}")
print(f"  schemas count:       {len(metadata.get('schemas', []))}")
print(f"  snapshots count:     {len(metadata.get('snapshots', []))}")
print(f"  partition-specs:     {len(metadata.get('partition-specs', []))}")
print(f"  sort-orders:         {len(metadata.get('sort-orders', []))}")


# ── Упражнение 2: Snapshot list ──────────────────────────────────────
print("\n" + "=" * 60)
print("Упражнение 2: Список snapshot из metadata file")
print("=" * 60)

for snap in metadata.get("snapshots", []):
    print(f"\n  Snapshot ID: {snap['snapshot-id']}")
    print(f"    timestamp-ms:    {snap.get('timestamp-ms')}")
    print(f"    operation:       {snap.get('summary', {}).get('operation', 'N/A')}")
    print(f"    manifest-list:   {os.path.basename(snap.get('manifest-list', ''))}")
    summary = snap.get("summary", {})
    print(f"    added-files:     {summary.get('added-data-files-count', 'N/A')}")
    print(f"    total-records:   {summary.get('total-records-count', 'N/A')}")


# ── Упражнение 3: Manifest files через pyiceberg API ────────────────
print("\n" + "=" * 60)
print("Упражнение 3: Manifest files (через pyiceberg inspect)")
print("=" * 60)

manifests = table.inspect.manifests()
manifest_data = manifests.to_pydict()
print(f"\nАктивных manifest-файлов: {len(manifest_data['path'])}")

for i in range(min(5, len(manifest_data["path"]))):
    print(f"\n  Manifest #{i + 1}:")
    print(f"    path:               ...{os.path.basename(manifest_data['path'][i])}")
    print(f"    length:             {manifest_data['length'][i]:,} bytes")
    print(f"    partition_spec_id:  {manifest_data['partition_spec_id'][i]}")
    print(f"    added_files_count:  {manifest_data['added_data_files_count'][i]}")
    print(f"    existing_files:     {manifest_data['existing_data_files_count'][i]}")


# ── Упражнение 4: Per-file statistics ────────────────────────────────
print("\n" + "=" * 60)
print("Упражнение 4: Per-file statistics (первые 3 data-файла)")
print("=" * 60)

files_table = table.inspect.files()
files_data = files_table.to_pydict()
print(f"\nВсего data-файлов в current snapshot: {len(files_data['file_path'])}")

for i in range(min(3, len(files_data["file_path"]))):
    print(f"\n  File #{i + 1}:")
    print(f"    path:         ...{os.path.basename(files_data['file_path'][i])}")
    print(f"    format:       {files_data['file_format'][i]}")
    print(f"    record_count: {files_data['record_count'][i]:,}")
    print(f"    file_size:    {files_data['file_size_in_bytes'][i]:,} bytes")

    # Partition values
    partition = files_data.get("partition", [{}])
    if i < len(partition):
        print(f"    partition:    {partition[i]}")


# ── Задания для самостоятельной работы ────────────────────────────────
print("\n" + "=" * 60)
print("📝 Задания для самостоятельной работы:")
print("=" * 60)
print("""
1. Подсчитайте суммарный размер всех data-файлов в current snapshot.
   Hint: sum(files_data['file_size_in_bytes'])

2. Найдите snapshot, в котором произошла schema evolution (добавление
   колонки priority). Как изменились schemas[] в metadata JSON?

3. Сравните manifest list из первого и последнего snapshot.
   Сколько manifest-файлов переиспользуется (same path)?

4. Для каждого manifest file подсчитайте, сколько partition days
   он покрывает. Какой manifest самый "широкий"?
""")
