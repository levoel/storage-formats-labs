"""
02_time_travel.py — Чтение конкретных версий Delta-таблицы

Цели:
  - Чтение таблицы по номеру версии
  - Сравнение row counts между версиями
  - Наблюдение за изменениями schema/data между версиями
  - Понимание, как log replay восстанавливает snapshot
"""

from deltalake import DeltaTable
import pyarrow.compute as pc

TABLE_PATH = "/app/data/orders"

# ── Упражнение 1: Текущая версия ─────────────────────────────────────
print("=" * 60)
print("Упражнение 1: Текущая версия и метаданные")
print("=" * 60)

dt = DeltaTable(TABLE_PATH)
print(f"\n  Current version: {dt.version()}")
print(f"  Schema: {dt.schema()}")
print(f"  Partition columns: {dt.metadata().partition_columns}")
print(f"  Files in current snapshot: {len(dt.files())}")

current = dt.to_pyarrow_table()
print(f"  Total rows: {current.num_rows:,}")


# ── Упражнение 2: Чтение по версиям ──────────────────────────────────
print("\n" + "=" * 60)
print("Упражнение 2: Row counts по версиям")
print("=" * 60)

for version in range(dt.version() + 1):
    dt_v = DeltaTable(TABLE_PATH, version=version)
    table = dt_v.to_pyarrow_table()
    print(f"\n  Version {version}: {table.num_rows:,} rows, {len(dt_v.files())} files")

    # Распределение по status
    status_col = table.column("status")
    unique = pc.value_counts(status_col)
    status_counts = {str(item["values"]): int(item["counts"]) for item in unique.to_pylist()}
    for status, count in sorted(status_counts.items()):
        print(f"    {status}: {count}")


# ── Упражнение 3: Сравнение двух версий ──────────────────────────────
print("\n" + "=" * 60)
print("Упражнение 3: Diff между версиями 0 и 2 (до и после UPDATE)")
print("=" * 60)

v0 = DeltaTable(TABLE_PATH, version=0).to_pyarrow_table()
v2 = DeltaTable(TABLE_PATH, version=2).to_pyarrow_table()

print(f"\n  Version 0 rows: {v0.num_rows:,}")
print(f"  Version 2 rows: {v2.num_rows:,}")

# Проверяем: 'returned' status появился только в v2
v0_statuses = set(pc.unique(v0.column("status")).to_pylist())
v2_statuses = set(pc.unique(v2.column("status")).to_pylist())
print(f"\n  Statuses in v0: {sorted(v0_statuses)}")
print(f"  Statuses in v2: {sorted(v2_statuses)}")
print(f"  New in v2:      {sorted(v2_statuses - v0_statuses)}")


# ── Упражнение 4: History через delta-rs ──────────────────────────────
print("\n" + "=" * 60)
print("Упражнение 4: Commit history")
print("=" * 60)

dt = DeltaTable(TABLE_PATH)
history = dt.history()

for entry in history:
    version = entry.get("version", "?")
    operation = entry.get("operation", "?")
    timestamp = entry.get("timestamp", "?")
    params = entry.get("operationParameters", {})
    print(f"\n  Version {version}: {operation}")
    print(f"    timestamp: {timestamp}")
    if params:
        for k, v in list(params.items())[:3]:
            print(f"    {k}: {v}")


# ── Задание: Самостоятельно ────────────────────────────────────────────
print("\n" + "=" * 60)
print("📝 Задания для самостоятельной работы:")
print("=" * 60)
print("""
1. Прочитайте версию 1 (после append). Убедитесь, что row count =
   version 0 rows + 200 appended rows.

2. Прочитайте версию 3 (после DELETE). Сколько строк было удалено?
   Какие order_id были в удалённых строках?

3. Проверьте: в версии 4 появилась партиция region='sa-east'.
   Сколько в ней строк?

4. Попробуйте прочитать версию -1 или версию 999.
   Какую ошибку вы получите?
""")
