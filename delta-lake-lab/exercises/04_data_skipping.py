"""
04_data_skipping.py — Наблюдение за data skipping через file-level statistics

Цели:
  - Прочитать stats из transaction log
  - Понять, как min/max stats позволяют пропускать файлы
  - Сравнить количество сканируемых файлов с predicate и без
  - Увидеть эффект партиционирования на data skipping
"""

import json
import os
import glob

from deltalake import DeltaTable
import pyarrow.compute as pc

TABLE_PATH = "/app/data/orders"
LOG_DIR = os.path.join(TABLE_PATH, "_delta_log")

# ── Упражнение 1: Собираем stats из текущего snapshot ────────────────
print("=" * 60)
print("Упражнение 1: File-level statistics из add-action")
print("=" * 60)

dt = DeltaTable(TABLE_PATH)
add_actions = dt.get_add_actions(flatten=True).to_pandas()

print(f"\n  Файлов в snapshot: {len(add_actions)}")
print(f"\n  Колонки stats:")
stats_cols = [c for c in add_actions.columns if "." in c or c in ("num_records", "size_bytes")]
for col in sorted(add_actions.columns):
    print(f"    {col}")


# ── Упражнение 2: Min/max stats для partition column ─────────────────
print("\n" + "=" * 60)
print("Упражнение 2: Partition values и data skipping")
print("=" * 60)

print("\n  Файлы по партициям:")
if "partition.region" in add_actions.columns:
    for region, group in add_actions.groupby("partition.region"):
        total_rows = group["num_records"].sum() if "num_records" in group.columns else "N/A"
        print(f"    region={region}: {len(group)} files, {total_rows} rows")


# ── Упражнение 3: Data skipping с predicate ──────────────────────────
print("\n" + "=" * 60)
print("Упражнение 3: Predicate pushdown — region='sa-east'")
print("=" * 60)

# Без predicate: все файлы
all_rows = dt.to_pyarrow_table()
print(f"\n  Без фильтра: {all_rows.num_rows:,} rows из {len(dt.files())} files")

# С partition predicate: только файлы region=sa-east
import pyarrow.dataset as ds

dataset = dt.to_pyarrow_dataset()
scanner = dataset.scanner(filter=ds.field("region") == "sa-east")
filtered = scanner.to_table()
print(f"  region='sa-east': {filtered.num_rows:,} rows")

# Проверяем: сколько fragments (файлов) задействовано
fragments = list(dataset.get_fragments(filter=ds.field("region") == "sa-east"))
print(f"  Fragments scanned: {len(fragments)} из {len(list(dataset.get_fragments()))}")


# ── Упражнение 4: Min/max stats для non-partition колонки ────────────
print("\n" + "=" * 60)
print("Упражнение 4: Stats для колонки 'amount' (min/max per file)")
print("=" * 60)

# Читаем stats из log JSON напрямую
json_files = sorted(glob.glob(os.path.join(LOG_DIR, "*.json")))
latest_json = json_files[-1]

print(f"\n  Stats из {os.path.basename(latest_json)}:")
with open(latest_json) as fp:
    for line in fp:
        action = json.loads(line)
        if "add" in action:
            add = action["add"]
            stats_str = add.get("stats")
            if stats_str:
                stats = json.loads(stats_str)
                min_amount = stats.get("minValues", {}).get("amount", "N/A")
                max_amount = stats.get("maxValues", {}).get("amount", "N/A")
                null_count = stats.get("nullCount", {}).get("amount", 0)
                print(f"    {add['path'][:50]}...")
                print(f"      amount: [{min_amount}, {max_amount}], nulls={null_count}")


# ── Задание: Самостоятельно ────────────────────────────────────────────
print("\n" + "=" * 60)
print("📝 Задания для самостоятельной работы:")
print("=" * 60)
print("""
1. Запрос: amount > 400.0. Сколько файлов можно пропустить
   на основе max(amount) < 400?

2. Запрос: region='eu-west' AND amount < 50.
   Сколько файлов скантируется? Сколько пропущено?

3. Почему data skipping по колонке 'status' (строка) менее
   эффективен, чем по 'amount' (число)?
   Подсказка: подумайте о распределении min/max для строк.

4. Добавьте 1000 строк с amount в [1.0, 2.0] в отдельную партицию.
   Проверьте: помогает ли data skipping при amount > 100?
""")
