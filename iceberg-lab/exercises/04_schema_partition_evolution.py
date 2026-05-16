"""
04_schema_partition_evolution.py — Schema и partition evolution в Iceberg

Цели:
  - Изучить schema evolution через schemas[] в metadata
  - Проверить field ID tracking: добавленные/удалённые колонки
  - Выполнить partition evolution и проверить multi-spec read
  - Убедиться, что старые файлы читаются корректно после evolution
"""

import json
import os
import glob
from datetime import datetime

import pyarrow as pa

from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.types import StringType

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


# ── Упражнение 1: Schema versions ──────────────────────────────────
print("=" * 60)
print("Упражнение 1: Все schema versions из metadata file")
print("=" * 60)

# Читаем metadata JSON для schema history
metadata_dir = os.path.join(WAREHOUSE_DIR, "lab.db", "events", "metadata")
metadata_files = sorted(glob.glob(os.path.join(metadata_dir, "v*.metadata.json")))
latest_meta_path = metadata_files[-1]

with open(latest_meta_path) as f:
    metadata = json.load(f)

schemas = metadata.get("schemas", [])
print(f"\nВсего schema versions: {len(schemas)}")
print(f"current-schema-id: {metadata.get('current-schema-id')}")

for schema in schemas:
    print(f"\n  Schema ID={schema['schema-id']}:")
    for field in schema.get("fields", []):
        required = "required" if field.get("required") else "optional"
        doc = f" — {field['doc']}" if field.get("doc") else ""
        print(f"    field_id={field['id']:>3}  {field['name']:<15} {field['type']:<12} {required}{doc}")


# ── Упражнение 2: Field ID tracking ─────────────────────────────────
print("\n" + "=" * 60)
print("Упражнение 2: Field ID tracking — как ID сохраняется при evolution")
print("=" * 60)

current_schema = table.schema()
print(f"\nТекущая schema (ID={current_schema.schema_id}):")
for field in current_schema.fields:
    print(f"  field_id={field.field_id:>3}  {field.name:<15} {field.field_type}")

print(f"\nLast assigned column ID: {metadata.get('last-column-id')}")
print(f"\nВажно: field_id монотонно растёт. Удалённая колонка")
print(f"не освобождает свой ID — новая колонка получает следующий.")


# ── Упражнение 3: Projection on read — старые файлы, новая schema ───
print("\n" + "=" * 60)
print("Упражнение 3: Projection on read — чтение старых данных")
print("=" * 60)

snapshots = table.inspect.snapshots().to_pydict()
snapshot_ids = snapshots["snapshot_id"]

# Первый snapshot — до добавления priority
first_snapshot_id = snapshot_ids[0]
first_data = table.scan(snapshot_id=first_snapshot_id).to_arrow()

print(f"\nSnapshot #{first_snapshot_id} (initial):")
print(f"  Колонки: {first_data.column_names}")
print(f"  Строк:   {first_data.num_rows}")

# Текущие данные
current_data = table.scan().to_arrow()
print(f"\nТекущий snapshot:")
print(f"  Колонки: {current_data.column_names}")
print(f"  Строк:   {current_data.num_rows}")

# Проверяем NULL в priority для строк из старых файлов
if "priority" in current_data.column_names:
    priority_col = current_data.column("priority")
    null_count = priority_col.null_count
    non_null_count = len(priority_col) - null_count
    print(f"\n  priority: {non_null_count:,} non-null, {null_count:,} null")
    print(f"  NULL = строки из файлов ДО schema evolution (projection on read)")


# ── Упражнение 4: Schema evolution — добавление новой колонки ────────
print("\n" + "=" * 60)
print("Упражнение 4: Schema evolution — добавление колонки (live demo)")
print("=" * 60)

schema_before = [f.name for f in table.schema().fields]
print(f"\nSchema до evolution:  {schema_before}")

# Добавляем колонку
with table.update_schema() as update:
    update.add_column("source_system", StringType(), doc="Originating system identifier")

table = catalog.load_table("lab.events")
schema_after = [f.name for f in table.schema().fields]
print(f"Schema после evolution: {schema_after}")
print(f"Новый field:            {set(schema_after) - set(schema_before)}")

# Проверяем: старые данные читаются без ошибок
data_after = table.scan().to_arrow()
print(f"\nЧтение после evolution: {data_after.num_rows} строк, ошибок: 0")
print(f"source_system null_count: {data_after.column('source_system').null_count}")


# ── Задания для самостоятельной работы ────────────────────────────────
print("\n" + "=" * 60)
print("📝 Задания для самостоятельной работы:")
print("=" * 60)
print("""
1. Переименуйте колонку 'category' → 'event_type' через table.update_schema().
   Проверьте: данные из старых файлов доступны под новым именем?

2. Найдите field_id колонки 'source_system' в metadata JSON.
   Подтвердите: ID = last-column-id из предыдущей schema + 1.

3. Попробуйте type promotion: измените тип 'user_id' с long на... 
   Какие type promotions разрешены в Iceberg? (Hint: int→long, float→double)

4. Изучите partition-specs[] в metadata JSON. Сколько spec versions?
   Добавьте новый partition field и проверьте multi-spec.
""")
