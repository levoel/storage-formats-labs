"""
Упражнение 2: Производительность сканирования (Scan Performance)
=================================================================

Цель: Сравнить производительность полного и фильтрованного сканирования
одних и тех же данных в Parquet, ORC, Arrow IPC и Lance.

Тесты:
  1. Full scan — чтение всех 800K строк, все колонки
  2. Column projection — чтение 3 из 11 колонок
  3. Predicate pushdown — фильтр region='eu-west' AND total > 100
  4. Aggregation — SUM(total) GROUP BY region через DuckDB

Запуск: python exercises/02_scan_performance.py
"""

import os
import time
import json

import pyarrow as pa
import pyarrow.feather as feather
import pyarrow.parquet as pq
import pyarrow.orc as orc
import pyarrow.ipc as ipc
import duckdb
import lance

DATA_DIR = "/app/data/format_comparison"
RESULTS_DIR = "/app/data/scan_results"
os.makedirs(RESULTS_DIR, exist_ok=True)

# Проверяем, что данные из упражнения 01 существуют
if not os.path.exists(os.path.join(DATA_DIR, "parquet_zstd.parquet")):
    print("⚠ Сначала запустите упражнение 01 для создания файлов в format_comparison/")
    exit(1)

N_RUNS = 3  # Среднее по нескольким запускам для стабильности


def benchmark(func, label, runs=N_RUNS):
    """Запускаем функцию несколько раз, возвращаем среднее время и результат."""
    times = []
    result = None
    for _ in range(runs):
        start = time.perf_counter()
        result = func()
        elapsed = time.perf_counter() - start
        times.append(elapsed)
    avg_time = sum(times) / len(times)
    return avg_time, result


# ═══════════════════════════════════════════════════════════════
# Тест 1: Full Scan — все строки, все колонки
# ═══════════════════════════════════════════════════════════════

print("=" * 70)
print("ТЕСТ 1: Full Scan (все строки, все колонки)")
print("=" * 70)

full_scan_results = {}

# Parquet
t, tbl = benchmark(lambda: pq.read_table(os.path.join(DATA_DIR, "parquet_zstd.parquet")))
full_scan_results["parquet_zstd"] = {"time": t, "rows": tbl.num_rows}
print(f"  Parquet (zstd):  {t:.4f}s | {tbl.num_rows:,} строк")

# ORC (меньше колонок — fair comparison отдельно)
t, tbl = benchmark(lambda: orc.read_table(os.path.join(DATA_DIR, "orc_zstd.orc")))
full_scan_results["orc_zstd"] = {"time": t, "rows": tbl.num_rows}
print(f"  ORC (zstd):      {t:.4f}s | {tbl.num_rows:,} строк (без nullable колонок)")

# Arrow IPC
def read_arrow_ipc():
    path = os.path.join(DATA_DIR, "arrow_zstd.arrow")
    with pa.OSFile(path, "rb") as f:
        reader = ipc.open_file(f)
        return reader.read_all()

t, tbl = benchmark(read_arrow_ipc)
full_scan_results["arrow_zstd"] = {"time": t, "rows": tbl.num_rows}
print(f"  Arrow IPC (zstd): {t:.4f}s | {tbl.num_rows:,} строк")

# Lance
t, tbl = benchmark(lambda: lance.dataset(os.path.join(DATA_DIR, "orders.lance")).to_table())
full_scan_results["lance"] = {"time": t, "rows": tbl.num_rows}
print(f"  Lance:           {t:.4f}s | {tbl.num_rows:,} строк")

print(f"\n  → Задание: Какой формат быстрее всего для full scan? Почему?")
print(f"  → Подсказка: Arrow IPC не требует декодирования (данные уже в Arrow-формате)")


# ═══════════════════════════════════════════════════════════════
# Тест 2: Column Projection — выбор 3 колонок из 11
# ═══════════════════════════════════════════════════════════════

print(f"\n{'=' * 70}")
print("ТЕСТ 2: Column Projection (order_id, region, total)")
print("=" * 70)

PROJ_COLS = ["order_id", "region", "total"]

projection_results = {}

t, tbl = benchmark(lambda: pq.read_table(
    os.path.join(DATA_DIR, "parquet_zstd.parquet"), columns=PROJ_COLS))
projection_results["parquet_zstd"] = {"time": t, "rows": tbl.num_rows}
print(f"  Parquet (zstd):  {t:.4f}s | {tbl.num_rows:,} строк × {tbl.num_columns} колонок")

t, tbl = benchmark(lambda: orc.read_table(
    os.path.join(DATA_DIR, "orc_zstd.orc"), columns=PROJ_COLS))
projection_results["orc_zstd"] = {"time": t, "rows": tbl.num_rows}
print(f"  ORC (zstd):      {t:.4f}s | {tbl.num_rows:,} строк × {tbl.num_columns} колонок")

# Arrow IPC — чтение всех колонок, потом select (нет column pushdown в IPC)
def read_arrow_projected():
    path = os.path.join(DATA_DIR, "arrow_zstd.arrow")
    with pa.OSFile(path, "rb") as f:
        reader = ipc.open_file(f)
        return reader.read_all().select(PROJ_COLS)

t, tbl = benchmark(read_arrow_projected)
projection_results["arrow_zstd"] = {"time": t, "rows": tbl.num_rows}
print(f"  Arrow IPC (zstd): {t:.4f}s | {tbl.num_rows:,} строк × {tbl.num_columns} колонок")

t, tbl = benchmark(lambda: lance.dataset(
    os.path.join(DATA_DIR, "orders.lance")).to_table(columns=PROJ_COLS))
projection_results["lance"] = {"time": t, "rows": tbl.num_rows}
print(f"  Lance:           {t:.4f}s | {tbl.num_rows:,} строк × {tbl.num_columns} колонок")

# TODO: Вычислите speedup column projection vs full scan для каждого формата.
#       Для каких форматов projection даёт наибольшее ускорение?
#       Почему Arrow IPC не ускоряется при projection?


# ═══════════════════════════════════════════════════════════════
# Тест 3: Predicate Pushdown — region='eu-west' AND total > 100
# ═══════════════════════════════════════════════════════════════

print(f"\n{'=' * 70}")
print("ТЕСТ 3: Predicate Pushdown (region='eu-west' AND total > 100)")
print("=" * 70)

filter_results = {}

# Parquet — predicate pushdown через row group statistics
import pyarrow.compute as pc
filter_expr = (pc.field("region") == "eu-west") & (pc.field("total") > 100)

t, tbl = benchmark(lambda: pq.read_table(
    os.path.join(DATA_DIR, "parquet_zstd.parquet"), filters=filter_expr))
filter_results["parquet_zstd"] = {"time": t, "rows": tbl.num_rows}
print(f"  Parquet (zstd):  {t:.4f}s | {tbl.num_rows:,} строк прошли фильтр")

# ORC — predicate pushdown
t, tbl = benchmark(lambda: orc.read_table(os.path.join(DATA_DIR, "orc_zstd.orc")))
orc_full = tbl
t2, filtered = benchmark(lambda: orc_full.filter(
    (pc.field("region") == "eu-west") & (pc.field("total") > 100)))
filter_results["orc_zstd"] = {"time": t + t2, "rows": filtered.num_rows}
print(f"  ORC (zstd):      {t + t2:.4f}s | {filtered.num_rows:,} строк (read + filter)")

# Arrow IPC — нет predicate pushdown, читаем всё
t, tbl = benchmark(read_arrow_ipc)
t2, filtered = benchmark(lambda: tbl.filter(filter_expr))
filter_results["arrow_zstd"] = {"time": t + t2, "rows": filtered.num_rows}
print(f"  Arrow IPC (zstd): {t + t2:.4f}s | {filtered.num_rows:,} строк (read + filter)")

# Lance — predicate pushdown
t, tbl = benchmark(lambda: lance.dataset(
    os.path.join(DATA_DIR, "orders.lance")).to_table(
    filter="region = 'eu-west' AND total > 100"))
filter_results["lance"] = {"time": t, "rows": tbl.num_rows}
print(f"  Lance:           {t:.4f}s | {tbl.num_rows:,} строк прошли фильтр")

print(f"\n  → Задание: Какой формат выигрывает при фильтрации? Почему?")
print(f"  → Задание: Отсортируйте данные по region перед записью в Parquet.")
print(f"     Как изменится predicate pushdown? (Подсказка: row group statistics)")


# ═══════════════════════════════════════════════════════════════
# Тест 4: Aggregation через DuckDB
# ═══════════════════════════════════════════════════════════════

print(f"\n{'=' * 70}")
print("ТЕСТ 4: DuckDB Aggregation — SUM(total) GROUP BY region")
print("=" * 70)

agg_results = {}
con = duckdb.connect()

# Parquet через DuckDB
query_pq = f"""
    SELECT region, SUM(total) as total_sum, COUNT(*) as cnt
    FROM read_parquet('{os.path.join(DATA_DIR, "parquet_zstd.parquet")}')
    GROUP BY region ORDER BY total_sum DESC
"""
t, result = benchmark(lambda: con.execute(query_pq).fetchall())
agg_results["parquet_zstd"] = {"time": t}
print(f"  Parquet (DuckDB): {t:.4f}s")
for row in result:
    print(f"    {row[0]:10s} | total: {row[1]:>14,.2f} | orders: {row[2]:>8,}")

# Lance через to_table → DuckDB
def lance_agg():
    tbl = lance.dataset(os.path.join(DATA_DIR, "orders.lance")).to_table(
        columns=["region", "total"])
    return con.execute("SELECT region, SUM(total), COUNT(*) FROM tbl GROUP BY region ORDER BY 2 DESC").fetchall()

t, _ = benchmark(lance_agg)
agg_results["lance"] = {"time": t}
print(f"\n  Lance (→ DuckDB): {t:.4f}s")

# TODO: Добавьте аналогичный DuckDB запрос для Arrow IPC файла.
#       DuckDB может читать Arrow IPC напрямую? Если нет — загрузите через PyArrow.

# TODO: Попробуйте GROUP BY region, status — как меняется время при большей кардинальности?

con.close()


# ═══════════════════════════════════════════════════════════════
# Сохраняем результаты в JSON
# ═══════════════════════════════════════════════════════════════

results = {
    "full_scan": {k: {"time_s": v["time"], "rows": v["rows"]} for k, v in full_scan_results.items()},
    "column_projection": {k: {"time_s": v["time"], "rows": v["rows"]} for k, v in projection_results.items()},
    "predicate_filter": {k: {"time_s": v["time"], "rows": v["rows"]} for k, v in filter_results.items()},
    "aggregation": {k: {"time_s": v["time"]} for k, v in agg_results.items()},
}

results_path = os.path.join(RESULTS_DIR, "scan_performance.json")
with open(results_path, "w") as f:
    json.dump(results, f, indent=2)

print(f"\n✅ Результаты сохранены: {results_path}")
print(f"   Используются в exercises/05_final_report.py для итогового отчёта")
