"""
05_change_data_feed.py — Чтение изменений между версиями через CDF

Цели:
  - Чтение CDF (table_changes) между версиями
  - Анализ _change_type: insert, update_preimage, update_postimage, delete
  - Построение инкрементального diff
  - Обследование директории _change_data/
"""

import os
import glob
import json

from deltalake import DeltaTable
import pyarrow as pa
import pyarrow.compute as pc

TABLE_PATH = "/app/data/orders"

# ── Упражнение 1: Обзор версий и операций ────────────────────────────
print("=" * 60)
print("Упражнение 1: Что произошло в каждой версии")
print("=" * 60)

dt = DeltaTable(TABLE_PATH)
history = dt.history()

for entry in history:
    version = entry.get("version", "?")
    operation = entry.get("operation", "?")
    metrics = entry.get("operationMetrics", {})
    print(f"\n  Version {version}: {operation}")
    if metrics:
        for k, v in sorted(metrics.items()):
            print(f"    {k}: {v}")


# ── Упражнение 2: Физические CDF-файлы ──────────────────────────────
print("\n" + "=" * 60)
print("Упражнение 2: Содержимое _change_data/")
print("=" * 60)

change_data_dir = os.path.join(TABLE_PATH, "_change_data")
if os.path.isdir(change_data_dir):
    cdf_files = []
    for root, dirs, files in os.walk(change_data_dir):
        for f in files:
            full_path = os.path.join(root, f)
            rel = os.path.relpath(full_path, change_data_dir)
            size = os.path.getsize(full_path)
            cdf_files.append((rel, size))

    print(f"\n  CDF файлов найдено: {len(cdf_files)}")
    for rel, size in sorted(cdf_files):
        print(f"    {rel}  ({size:,} bytes)")
else:
    print("\n  Директория _change_data/ не найдена.")
    print("  CDF может быть реконструирован из add/remove action.")


# ── Упражнение 3: Чтение CDF между версиями ─────────────────────────
print("\n" + "=" * 60)
print("Упражнение 3: CDF — изменения v1 → v2 (UPDATE)")
print("=" * 60)

# Читаем CDF между версиями
# delta-rs: load_cdf() для чтения change data feed
try:
    cdf_table = dt.load_cdf(starting_version=2, ending_version=2)
    cdf_df = cdf_table.to_pandas()

    print(f"\n  Записей в CDF: {len(cdf_df)}")
    print(f"\n  Типы изменений:")
    if "_change_type" in cdf_df.columns:
        for change_type, count in cdf_df["_change_type"].value_counts().items():
            print(f"    {change_type}: {count}")

        # Показываем примеры update_preimage / update_postimage
        for ct in ["update_preimage", "update_postimage"]:
            subset = cdf_df[cdf_df["_change_type"] == ct].head(3)
            if not subset.empty:
                print(f"\n  Примеры {ct}:")
                for _, row in subset.iterrows():
                    print(f"    order_id={row['order_id']}, status={row['status']}, amount={row['amount']}")
    else:
        print("    Колонка _change_type не найдена")
        print(f"    Доступные колонки: {list(cdf_df.columns)}")
except Exception as e:
    print(f"\n  Ошибка чтения CDF: {type(e).__name__}: {e}")
    print("  Попробуем альтернативный подход через diff версий...")


# ── Упражнение 4: CDF для DELETE (version 3) ────────────────────────
print("\n" + "=" * 60)
print("Упражнение 4: CDF — удаления в v3 (DELETE cancelled)")
print("=" * 60)

try:
    cdf_v3 = dt.load_cdf(starting_version=3, ending_version=3)
    cdf_v3_df = cdf_v3.to_pandas()

    print(f"\n  Записей в CDF v3: {len(cdf_v3_df)}")
    if "_change_type" in cdf_v3_df.columns:
        for change_type, count in cdf_v3_df["_change_type"].value_counts().items():
            print(f"    {change_type}: {count}")

        deletes = cdf_v3_df[cdf_v3_df["_change_type"] == "delete"]
        if not deletes.empty:
            print(f"\n  Удалённые заказы (первые 5):")
            for _, row in deletes.head(5).iterrows():
                print(f"    order_id={row['order_id']}, status={row['status']}, region={row['region']}")
except Exception as e:
    print(f"\n  Ошибка чтения CDF v3: {e}")


# ── Упражнение 5: Полный CDF — все версии ───────────────────────────
print("\n" + "=" * 60)
print("Упражнение 5: Полный CDF (все версии)")
print("=" * 60)

try:
    full_cdf = dt.load_cdf(starting_version=0, ending_version=dt.version())
    full_df = full_cdf.to_pandas()

    print(f"\n  Всего записей в CDF: {len(full_df)}")
    if "_change_type" in full_df.columns:
        print("\n  По типам:")
        for ct, count in full_df["_change_type"].value_counts().items():
            print(f"    {ct}: {count}")

    if "_commit_version" in full_df.columns:
        print("\n  По версиям:")
        for ver, count in sorted(full_df["_commit_version"].value_counts().items()):
            print(f"    Version {ver}: {count} changes")
except Exception as e:
    print(f"\n  Ошибка полного CDF: {e}")


# ── Задание: Самостоятельно ────────────────────────────────────────────
print("\n" + "=" * 60)
print("📝 Задания для самостоятельной работы:")
print("=" * 60)
print("""
1. Прочитайте CDF для version 4 (append sa-east).
   Какой _change_type у добавленных строк?

2. Постройте инкрементальный diff: для каждой версии
   подсчитайте net change (inserts - deletes).

3. Используя update_preimage и update_postimage из v2,
   определите: какие конкретно колонки изменились?
   (сравните preimage и postimage по order_id)

4. Обследуйте: занимают ли CDF-файлы значительный объём
   по сравнению с основными данными?
""")
