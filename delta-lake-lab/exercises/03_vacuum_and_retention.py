"""
03_vacuum_and_retention.py — VACUUM: наблюдение за удалением файлов

Цели:
  - Понять, какие файлы считаются «unreferenced»
  - Наблюдать список файлов до и после VACUUM
  - Проверить, что time travel ломается после VACUUM
  - Изучить retention period и safety checks
"""

import os
import glob

from deltalake import DeltaTable

TABLE_PATH = "/app/data/orders"

# ── Упражнение 1: Физические файлы vs текущий snapshot ────────────────
print("=" * 60)
print("Упражнение 1: Физические файлы vs snapshot")
print("=" * 60)

# Все Parquet-файлы на диске (рекурсивно, исключая _delta_log)
all_parquet_files = set()
for root, dirs, files in os.walk(TABLE_PATH):
    # Пропускаем _delta_log и _change_data
    if "_delta_log" in root or "_change_data" in root:
        continue
    for f in files:
        if f.endswith(".parquet"):
            rel_path = os.path.relpath(os.path.join(root, f), TABLE_PATH)
            all_parquet_files.add(rel_path)

dt = DeltaTable(TABLE_PATH)
snapshot_files = set(dt.files())

orphaned = all_parquet_files - snapshot_files
print(f"\n  Физических Parquet-файлов на диске: {len(all_parquet_files)}")
print(f"  Файлов в текущем snapshot:          {len(snapshot_files)}")
print(f"  Orphaned (не в snapshot):            {len(orphaned)}")

if orphaned:
    print(f"\n  Первые 5 orphaned файлов:")
    for f in sorted(orphaned)[:5]:
        size = os.path.getsize(os.path.join(TABLE_PATH, f))
        print(f"    {f}  ({size:,} bytes)")


# ── Упражнение 2: Dry-run VACUUM ─────────────────────────────────────
print("\n" + "=" * 60)
print("Упражнение 2: Dry-run VACUUM (retention = 0 hours)")
print("=" * 60)

# dry_run=True — показывает файлы, которые БУДУТ удалены, но не удаляет
files_to_delete = dt.vacuum(
    retention_hours=0,
    dry_run=True,
    enforce_retention_duration=False,
)

print(f"\n  Файлов к удалению (dry run): {len(files_to_delete)}")
for f in files_to_delete[:5]:
    print(f"    {f}")
if len(files_to_delete) > 5:
    print(f"    ... и ещё {len(files_to_delete) - 5}")


# ── Упражнение 3: Проверяем time travel ДО vacuum ────────────────────
print("\n" + "=" * 60)
print("Упражнение 3: Time travel работает ДО vacuum")
print("=" * 60)

try:
    dt_v0 = DeltaTable(TABLE_PATH, version=0)
    v0_data = dt_v0.to_pyarrow_table()
    print(f"\n  ✓ Version 0 readable: {v0_data.num_rows:,} rows")
except Exception as e:
    print(f"\n  ✗ Version 0 error: {e}")


# ── Упражнение 4: Выполняем VACUUM ──────────────────────────────────
print("\n" + "=" * 60)
print("Упражнение 4: Выполняем VACUUM (retention = 0 hours)")
print("=" * 60)

deleted = dt.vacuum(
    retention_hours=0,
    dry_run=False,
    enforce_retention_duration=False,
)
print(f"\n  Удалено файлов: {len(deleted)}")

# Пересчитываем файлы
remaining_parquet = set()
for root, dirs, files in os.walk(TABLE_PATH):
    if "_delta_log" in root or "_change_data" in root:
        continue
    for f in files:
        if f.endswith(".parquet"):
            rel_path = os.path.relpath(os.path.join(root, f), TABLE_PATH)
            remaining_parquet.add(rel_path)

print(f"  Parquet-файлов осталось: {len(remaining_parquet)}")
print(f"  Файлов в snapshot:       {len(snapshot_files)}")


# ── Упражнение 5: Time travel ПОСЛЕ vacuum ───────────────────────────
print("\n" + "=" * 60)
print("Упражнение 5: Time travel ПОСЛЕ vacuum")
print("=" * 60)

try:
    dt_v0 = DeltaTable(TABLE_PATH, version=0)
    v0_data = dt_v0.to_pyarrow_table()
    print(f"\n  Version 0 readable: {v0_data.num_rows:,} rows")
    print("  (Если данные не изменились — файлы v0 совпадают с текущим snapshot)")
except Exception as e:
    print(f"\n  ✗ Version 0 error after VACUUM: {type(e).__name__}")
    print(f"    {str(e)[:200]}")
    print("\n  → VACUUM удалил файлы, на которые ссылается v0!")
    print("    Это ожидаемое поведение: time travel ограничен retention period.")


# ── Задание: Самостоятельно ────────────────────────────────────────────
print("\n" + "=" * 60)
print("📝 Задания для самостоятельной работы:")
print("=" * 60)
print("""
1. Проверьте: текущая версия (latest) всё ещё читается после VACUUM?

2. Попробуйте VACUUM с retention_hours=168 (7 дней, default).
   Будут ли файлы к удалению? Почему?

3. Проверьте директорию _change_data/ — VACUUM удалил CDF-файлы?

4. Создайте новую версию (append данных), затем VACUUM с retention=0.
   Убедитесь, что версия, созданная только что, всё ещё читается.
""")
