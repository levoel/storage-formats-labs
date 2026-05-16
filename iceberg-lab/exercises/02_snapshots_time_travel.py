"""
02_snapshots_time_travel.py — Snapshots и time travel в Iceberg

Цели:
  - Перечислить все snapshot и их метаданные
  - Прочитать данные на конкретную версию (time travel по snapshot-id)
  - Сравнить содержимое таблицы между snapshot
  - Понять операции append/overwrite/delete через snapshot summary
"""

import os
from datetime import datetime

import pyarrow.compute as pc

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


# ── Упражнение 1: Список всех snapshot ──────────────────────────────
print("=" * 60)
print("Упражнение 1: Все snapshot таблицы")
print("=" * 60)

snapshots_table = table.inspect.snapshots()
snap_data = snapshots_table.to_pydict()

print(f"\nВсего snapshot: {len(snap_data['committed_at'])}")
for i in range(len(snap_data["committed_at"])):
    print(f"\n  Snapshot #{i + 1}:")
    print(f"    snapshot_id:   {snap_data['snapshot_id'][i]}")
    print(f"    committed_at:  {snap_data['committed_at'][i]}")
    print(f"    operation:     {snap_data['operation'][i]}")
    summary = snap_data.get("summary", [{}])
    if i < len(summary) and summary[i]:
        s = summary[i]
        if isinstance(s, dict):
            for key in ["added-data-files-count", "total-records-count", "added-records-count"]:
                if key in s:
                    print(f"    {key}: {s[key]}")


# ── Упражнение 2: Time travel — чтение конкретного snapshot ──────────
print("\n" + "=" * 60)
print("Упражнение 2: Time travel по snapshot-id")
print("=" * 60)

snapshot_ids = snap_data["snapshot_id"]

# Первый snapshot (initial insert)
first_id = snapshot_ids[0]
print(f"\nЧтение snapshot #{first_id} (initial insert)...")
first_scan = table.scan(snapshot_id=first_id)
first_data = first_scan.to_arrow()
print(f"  Строк: {first_data.num_rows}")
print(f"  Колонок: {first_data.column_names}")

# Текущий snapshot
print(f"\nЧтение текущего snapshot...")
current_data = table.scan().to_arrow()
print(f"  Строк: {current_data.num_rows}")
print(f"  Колонок: {current_data.column_names}")

print(f"\n  Разница: {first_data.num_rows} → {current_data.num_rows} строк")
print(f"  Новые колонки: {set(current_data.column_names) - set(first_data.column_names)}")


# ── Упражнение 3: Сравнение данных между snapshot ────────────────────
print("\n" + "=" * 60)
print("Упражнение 3: Сравнение snapshot — что изменилось?")
print("=" * 60)

for i, sid in enumerate(snapshot_ids):
    scan = table.scan(snapshot_id=sid)
    data = scan.to_arrow()

    # Считаем статистику
    row_count = data.num_rows
    col_count = len(data.column_names)

    # Сумма amount
    amount_sum = pc.sum(data.column("amount")).as_py()

    # Уникальные категории
    unique_cats = pc.unique(data.column("category")).to_pylist()

    print(f"\n  Snapshot #{i + 1} (id={sid}):")
    print(f"    rows:       {row_count:,}")
    print(f"    columns:    {col_count}")
    print(f"    sum(amount): {amount_sum:,.2f}")
    print(f"    categories:  {sorted(unique_cats)}")


# ── Упражнение 4: History — линейная история операций ────────────────
print("\n" + "=" * 60)
print("Упражнение 4: История операций")
print("=" * 60)

history = table.inspect.history()
hist_data = history.to_pydict()

print(f"\nИстория ({len(hist_data['made_current_at'])} записей):")
for i in range(len(hist_data["made_current_at"])):
    print(f"  {hist_data['made_current_at'][i]}: "
          f"snapshot {hist_data['snapshot_id'][i]} "
          f"(parent: {hist_data.get('parent_id', ['N/A'])[i]})")


# ── Задания для самостоятельной работы ────────────────────────────────
print("\n" + "=" * 60)
print("📝 Задания для самостоятельной работы:")
print("=" * 60)
print("""
1. Найдите snapshot, после которого количество строк УМЕНЬШИЛОСЬ.
   Какая операция его вызвала? (overwrite/delete)

2. Прочитайте данные на snapshot ДО schema evolution (до добавления
   колонки priority). Проверьте: колонка priority отсутствует?

3. Для каждого snapshot подсчитайте количество уникальных регионов.
   В каком snapshot появился новый регион (если был)?

4. Вычислите разницу sum(amount) между первым и последним snapshot.
   Какой процент данных был удалён/добавлен?
""")
