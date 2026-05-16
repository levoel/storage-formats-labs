"""
02_merge_engines.py — Сравнение merge engine в Paimon: deduplicate, partial-update, aggregate

Цели:
  - Понять, как merge engine определяет поведение при upsert
  - Сравнить deduplicate (полная замена), partial-update, aggregate
  - Увидеть разницу в результате чтения после одинаковых операций записи
  - Понять роль sequence.field в определении "свежести" записи
"""

import os
import random
import shutil

import pyarrow as pa
from pypaimon import CatalogFactory, Schema

random.seed(42)

DATA_DIR = "/app/data"
WAREHOUSE_DIR = os.path.join(DATA_DIR, "warehouse")
TEST_WAREHOUSE = os.path.join(DATA_DIR, "test_merge")

# Очистка тестового warehouse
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
    """Читает все данные."""
    rb = table.new_read_builder()
    tr = rb.new_read()
    splits = rb.new_scan().plan().splits()
    return tr.to_arrow(splits)


# ── Упражнение 1: Deduplicate merge engine ──────────────────────────
print("=" * 60)
print("Упражнение 1: Deduplicate merge engine")
print("=" * 60)
print("""
Deduplicate — дефолтный merge engine. При совпадении primary key
более новая запись (по sequence field) полностью заменяет старую.
""")

dedup_schema = Schema(
    pa_schema=pa.schema([
        ("user_id", pa.int64()),
        ("name", pa.string()),
        ("email", pa.string()),
        ("score", pa.int64()),
        ("updated_at", pa.string()),
    ]),
    primary_keys=["user_id"],
    options={
        "bucket": "1",
        "merge-engine": "deduplicate",
        "sequence.field": "updated_at",
    },
)
catalog.create_table("test.users_dedup", dedup_schema, False)
table_dedup = catalog.get_table("test.users_dedup")

# Первая запись
initial = pa.table({
    "user_id": pa.array([1, 2, 3], type=pa.int64()),
    "name": pa.array(["Alice", "Bob", "Carol"], type=pa.string()),
    "email": pa.array(["alice@v1.com", "bob@v1.com", "carol@v1.com"], type=pa.string()),
    "score": pa.array([100, 200, 300], type=pa.int64()),
    "updated_at": pa.array(["2024-01-01", "2024-01-01", "2024-01-01"], type=pa.string()),
})
write_to_table(table_dedup, initial)

# Обновление — полная замена
update = pa.table({
    "user_id": pa.array([1, 2], type=pa.int64()),
    "name": pa.array(["Alice Updated", "Bob Updated"], type=pa.string()),
    "email": pa.array(["alice@v2.com", "bob@v2.com"], type=pa.string()),
    "score": pa.array([150, 250], type=pa.int64()),
    "updated_at": pa.array(["2024-06-01", "2024-06-01"], type=pa.string()),
})
write_to_table(table_dedup, update)

result = read_table(table_dedup)
print(f"\n  Результат (deduplicate):")
print(f"  Строк: {result.num_rows}")
for i in range(result.num_rows):
    print(f"    user_id={result.column('user_id')[i].as_py()}  "
          f"name={result.column('name')[i].as_py()}  "
          f"email={result.column('email')[i].as_py()}  "
          f"score={result.column('score')[i].as_py()}")
print("  → Полная замена: name, email, score — все поля обновлены")


# ── Упражнение 2: Aggregate merge engine ────────────────────────────
print("\n" + "=" * 60)
print("Упражнение 2: Aggregate merge engine")
print("=" * 60)
print("""
Aggregate — каждое поле имеет свою функцию агрегации (sum, max, min, count...).
При совпадении primary key значения агрегируются, а не заменяются.
""")

agg_schema = Schema(
    pa_schema=pa.schema([
        ("region", pa.string()),
        ("order_count", pa.int64()),
        ("total_revenue", pa.float64()),
        ("max_order", pa.float64()),
    ]),
    primary_keys=["region"],
    options={
        "bucket": "1",
        "merge-engine": "aggregation",
        "fields.order_count.aggregate-function": "sum",
        "fields.total_revenue.aggregate-function": "sum",
        "fields.max_order.aggregate-function": "max",
    },
)
catalog.create_table("test.metrics_agg", agg_schema, False)
table_agg = catalog.get_table("test.metrics_agg")

# Первый batch
batch1 = pa.table({
    "region": pa.array(["eu", "us", "ap"], type=pa.string()),
    "order_count": pa.array([100, 150, 80], type=pa.int64()),
    "total_revenue": pa.array([10000.0, 15000.0, 8000.0], type=pa.float64()),
    "max_order": pa.array([500.0, 800.0, 300.0], type=pa.float64()),
})
write_to_table(table_agg, batch1)

# Второй batch — значения агрегируются
batch2 = pa.table({
    "region": pa.array(["eu", "us", "ap"], type=pa.string()),
    "order_count": pa.array([50, 75, 40], type=pa.int64()),
    "total_revenue": pa.array([5000.0, 7500.0, 4000.0], type=pa.float64()),
    "max_order": pa.array([600.0, 700.0, 400.0], type=pa.float64()),
})
write_to_table(table_agg, batch2)

result_agg = read_table(table_agg)
print(f"\n  Результат (aggregate):")
print(f"  Строк: {result_agg.num_rows}")
for i in range(result_agg.num_rows):
    print(f"    region={result_agg.column('region')[i].as_py()}  "
          f"order_count={result_agg.column('order_count')[i].as_py()}  "
          f"total_revenue={result_agg.column('total_revenue')[i].as_py()}  "
          f"max_order={result_agg.column('max_order')[i].as_py()}")
print("  → sum(order_count), sum(total_revenue), max(max_order)")


# ── Упражнение 3: Сравнение файловых структур ───────────────────────
print("\n" + "=" * 60)
print("Упражнение 3: Сравнение файловых структур merge engines")
print("=" * 60)

for name in ["test.users_dedup", "test.metrics_agg"]:
    table_dir = os.path.join(TEST_WAREHOUSE, "test.db", name.split(".")[1])
    file_count = 0
    total_size = 0
    for root, _, files in os.walk(table_dir):
        if "snapshot" in root or "schema" in root or "manifest" in root:
            continue
        for f in files:
            fp = os.path.join(root, f)
            file_count += 1
            total_size += os.path.getsize(fp)

    print(f"\n  {name}:")
    print(f"    Data files: {file_count}")
    print(f"    Total size: {total_size:,} bytes")


# ── Упражнение 4: Предварительная таблица из основного warehouse ────
print("\n" + "=" * 60)
print("Упражнение 4: Чтение таблиц из основного warehouse")
print("=" * 60)

main_catalog = CatalogFactory.create({
    "warehouse": f"file://{WAREHOUSE_DIR}",
})

for name in ["default.orders_pk", "default.orders_append", "default.orders_agg"]:
    table = main_catalog.get_table(name)
    data = read_table(table)
    print(f"\n  {name}: {data.num_rows} строк, {data.column_names}")

# Cleanup
shutil.rmtree(TEST_WAREHOUSE, ignore_errors=True)


# ── Задания для самостоятельной работы ────────────────────────────────
print("\n" + "=" * 60)
print("📝 Задания для самостоятельной работы:")
print("=" * 60)
print("""
1. Создайте таблицу с partial-update merge engine. Запишите запись
   с user_id=1, name="Alice", email=None. Затем обновите только email.
   Проверьте: сохранилось ли name?

2. Для aggregate таблицы добавьте поле с функцией 'count'.
   Сколько раз обновлялся каждый region?

3. Измерьте: после 10 upsert-ов в deduplicate-таблицу с 1000 ключами,
   сколько SST-файлов создаётся? Как LSM-tree организует данные?

4. Создайте таблицу с merge-engine=first-row. Запишите 3 записи
   с одинаковым ключом но разными значениями. Какая запись остаётся?
""")
