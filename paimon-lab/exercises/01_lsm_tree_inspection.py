"""
01_lsm_tree_inspection.py — Инспекция LSM-tree структуры Paimon-таблицы

Цели:
  - Понять файловую структуру Paimon: snapshot → manifest → data files (SST)
  - Прочитать snapshot JSON и изучить его содержимое
  - Найти SST-файлы (Parquet-backed) и изучить их организацию по level-ам
  - Измерить размер каждого уровня LSM-дерева
  - Понять разницу между sorted runs и levels
"""

import json
import os
import glob

import pyarrow.parquet as pq

DATA_DIR = "/app/data"
WAREHOUSE_DIR = os.path.join(DATA_DIR, "warehouse")
PK_TABLE_DIR = os.path.join(WAREHOUSE_DIR, "default.db", "orders_pk")


# ── Упражнение 1: Структура директорий таблицы ─────────────────────
print("=" * 60)
print("Упражнение 1: Файловая структура Paimon-таблицы")
print("=" * 60)

print(f"\nТаблица: {PK_TABLE_DIR}\n")

if os.path.exists(PK_TABLE_DIR):
    for root, dirs, files in os.walk(PK_TABLE_DIR):
        level = root.replace(PK_TABLE_DIR, "").count(os.sep)
        indent = "  " * level
        dirname = os.path.basename(root)
        print(f"  {indent}{dirname}/")
        if level < 4:
            sub_indent = "  " * (level + 1)
            for f in sorted(files)[:10]:
                size = os.path.getsize(os.path.join(root, f))
                print(f"  {sub_indent}{f}  ({size:,} bytes)")
            if len(files) > 10:
                print(f"  {sub_indent}... и ещё {len(files) - 10} файл(ов)")
else:
    print("  ⚠ Таблица не найдена")


# ── Упражнение 2: Snapshot файлы ────────────────────────────────────
print("\n" + "=" * 60)
print("Упражнение 2: Snapshot metadata")
print("=" * 60)

snapshot_dir = os.path.join(PK_TABLE_DIR, "snapshot")
if os.path.exists(snapshot_dir):
    snapshot_files = sorted(os.listdir(snapshot_dir))
    print(f"\nSnapshot директория: {snapshot_dir}")
    print(f"Файлов: {len(snapshot_files)}")

    for sf in snapshot_files:
        sf_path = os.path.join(snapshot_dir, sf)
        if os.path.isfile(sf_path):
            size = os.path.getsize(sf_path)
            print(f"\n  📄 {sf}  ({size:,} bytes)")

            try:
                with open(sf_path) as f:
                    snap_data = json.load(f)
                print(f"    version:         {snap_data.get('version', 'N/A')}")
                print(f"    id:              {snap_data.get('id', 'N/A')}")
                print(f"    schemaId:        {snap_data.get('schemaId', 'N/A')}")
                print(f"    commitKind:      {snap_data.get('commitKind', 'N/A')}")
                print(f"    timeMillis:      {snap_data.get('timeMillis', 'N/A')}")
                print(f"    totalRecordCount:{snap_data.get('totalRecordCount', 'N/A')}")
                print(f"    deltaRecordCount:{snap_data.get('deltaRecordCount', 'N/A')}")
                print(f"    baseManifestList:{snap_data.get('baseManifestList', 'N/A')}")
                print(f"    deltaManifestList:{snap_data.get('deltaManifestList', 'N/A')}")
            except (json.JSONDecodeError, UnicodeDecodeError):
                print(f"    (Бинарный формат, не JSON)")
else:
    print("  ⚠ Snapshot директория не найдена")


# ── Упражнение 3: Schema файл ───────────────────────────────────────
print("\n" + "=" * 60)
print("Упражнение 3: Schema definition")
print("=" * 60)

schema_dir = os.path.join(PK_TABLE_DIR, "schema")
if os.path.exists(schema_dir):
    schema_files = sorted(os.listdir(schema_dir))
    print(f"\nSchema файлов: {len(schema_files)}")

    for sf in schema_files:
        sf_path = os.path.join(schema_dir, sf)
        size = os.path.getsize(sf_path)
        print(f"\n  📄 {sf}  ({size:,} bytes)")

        try:
            with open(sf_path) as f:
                schema_data = json.load(f)
            print(f"    id:             {schema_data.get('id', 'N/A')}")
            fields = schema_data.get("fields", [])
            print(f"    fields ({len(fields)}):")
            for field in fields:
                print(f"      {field.get('name')}: {field.get('type')}  (id={field.get('id')})")
            print(f"    primaryKeys:    {schema_data.get('primaryKeys', [])}")
            print(f"    partitionKeys:  {schema_data.get('partitionKeys', [])}")
            options = schema_data.get("options", {})
            print(f"    options:")
            for k, v in options.items():
                print(f"      {k}: {v}")
        except (json.JSONDecodeError, UnicodeDecodeError):
            print(f"    (Не JSON)")
else:
    print("  ⚠ Schema директория не найдена")


# ── Упражнение 4: SST (data) файлы ──────────────────────────────────
print("\n" + "=" * 60)
print("Упражнение 4: SST-файлы (data files, Parquet-backed)")
print("=" * 60)

# Paimon хранит data в bucket-директориях: partition/bucket-N/
data_files = []
for root, dirs, files in os.walk(PK_TABLE_DIR):
    if "snapshot" in root or "schema" in root or "manifest" in root:
        continue
    for f in files:
        if f.endswith(".orc") or f.endswith(".parquet") or f.startswith("data-"):
            full_path = os.path.join(root, f)
            rel_path = os.path.relpath(full_path, PK_TABLE_DIR)
            size = os.path.getsize(full_path)
            data_files.append({"path": rel_path, "size": size, "full_path": full_path, "name": f})

print(f"\nНайдено data-файлов: {len(data_files)}")
total_data_size = sum(f["size"] for f in data_files)
print(f"Общий размер: {total_data_size:,} bytes")

for df in sorted(data_files, key=lambda x: x["path"])[:10]:
    print(f"\n  📄 {df['path']}  ({df['size']:,} bytes)")

    # Попробовать прочитать как Parquet
    try:
        pf = pq.read_table(df["full_path"])
        print(f"    Формат: Parquet")
        print(f"    Rows: {pf.num_rows}")
        print(f"    Columns: {pf.column_names[:6]}")
    except Exception:
        print(f"    (Не удалось прочитать как Parquet — возможно ORC)")

if len(data_files) > 10:
    print(f"\n  ... и ещё {len(data_files) - 10} файл(ов)")


# ── Упражнение 5: Manifest файлы ────────────────────────────────────
print("\n" + "=" * 60)
print("Упражнение 5: Manifest files")
print("=" * 60)

manifest_dir = os.path.join(PK_TABLE_DIR, "manifest")
if os.path.exists(manifest_dir):
    manifest_files = sorted(os.listdir(manifest_dir))
    print(f"\nManifest директория: {manifest_dir}")
    print(f"Файлов: {len(manifest_files)}")

    for mf in manifest_files[:10]:
        mf_path = os.path.join(manifest_dir, mf)
        size = os.path.getsize(mf_path)
        ext = "list" if "list" in mf else "manifest"
        print(f"  📄 {mf}  ({size:,} bytes)  [{ext}]")

    if len(manifest_files) > 10:
        print(f"  ... и ещё {len(manifest_files) - 10} файл(ов)")
else:
    print("  ⚠ Manifest директория не найдена")


# ── Задания для самостоятельной работы ────────────────────────────────
print("\n" + "=" * 60)
print("📝 Задания для самостоятельной работы:")
print("=" * 60)
print("""
1. Подсчитайте суммарный размер всех SST-файлов vs manifest-файлов.
   Какой overhead создаёт metadata?

2. Найдите, в каких bucket-директориях больше всего файлов.
   Как bucket assignment влияет на распределение?

3. Прочитайте manifest-файл как Parquet (Paimon manifest — это Parquet).
   Какие колонки он содержит? Что означает каждое поле?

4. Сравните snapshot-1 и snapshot-3. Как изменился totalRecordCount
   и deltaRecordCount? Почему totalRecordCount может не равняться
   сумме всех вставленных строк?
""")
