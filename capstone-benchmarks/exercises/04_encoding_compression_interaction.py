"""
Упражнение 4: Взаимодействие кодировок и компрессии (Encoding × Compression)
==============================================================================

Цель: Исследовать, как выбор кодировки (encoding) влияет на эффективность
компрессии (compression) на реальном многоколоночном датасете.

Расширяет концепцию из M08 (encoding-benchmarks lab) на реальные данные
capstone-проекта. Вместо синтетических колонок — orders с 11 полями разных типов.

Эксперименты:
  1. Базовая линия — Parquet с дефолтными настройками
  2. Per-column encoding — оптимальная кодировка для каждого типа колонки
  3. Encoding + Compression matrix — encoding × compression grid
  4. Sorted vs unsorted — влияние сортировки на encoding + compression

Запуск: python exercises/04_encoding_compression_interaction.py
"""

import os
import time
import json

import pyarrow as pa
import pyarrow.feather as feather
import pyarrow.parquet as pq
import pyarrow.compute as pc

OUTPUT_DIR = "/app/data/encoding_interaction"
RESULTS_DIR = "/app/data/scan_results"
os.makedirs(OUTPUT_DIR, exist_ok=True)
os.makedirs(RESULTS_DIR, exist_ok=True)

# Загрузка данных
SOURCE = "/app/data/orders.arrow"
orders = feather.read_table(SOURCE)
print(f"Загружено: {orders.num_rows:,} строк, {orders.num_columns} колонок\n")


def write_parquet_and_measure(table, filename, **kwargs):
    """Записываем Parquet, возвращаем размер и время."""
    path = os.path.join(OUTPUT_DIR, filename)
    start = time.perf_counter()
    pq.write_table(table, path, **kwargs)
    write_time = time.perf_counter() - start
    size = os.path.getsize(path)
    return size, write_time, path


def format_size(size_bytes):
    """Человекочитаемый размер."""
    if size_bytes >= 1024 * 1024:
        return f"{size_bytes / (1024 * 1024):.2f} MB"
    return f"{size_bytes / 1024:.1f} KB"


# ═══════════════════════════════════════════════════════════════
# Эксперимент 1: Базовая линия — дефолтные настройки Parquet
# ═══════════════════════════════════════════════════════════════

print("=" * 70)
print("ЭКСПЕРИМЕНТ 1: Базовая линия (default Parquet settings)")
print("=" * 70)

defaults = [
    ("baseline_none.parquet",   {"compression": "none"}),
    ("baseline_snappy.parquet", {"compression": "snappy"}),
    ("baseline_zstd.parquet",   {"compression": "zstd"}),
    ("baseline_zstd9.parquet",  {"compression": "zstd", "compression_level": 9}),
]

baseline_results = {}
for filename, kwargs in defaults:
    size, wtime, _ = write_parquet_and_measure(orders, filename, **kwargs)
    baseline_results[filename] = {"size": size, "write_time": wtime}
    print(f"  {filename:30s} | {format_size(size):>10s} | write: {wtime:.3f}s")

baseline_size = baseline_results["baseline_zstd.parquet"]["size"]
print(f"\n  Baseline (zstd): {format_size(baseline_size)}")


# ═══════════════════════════════════════════════════════════════
# Эксперимент 2: Per-column оптимальные кодировки
# ═══════════════════════════════════════════════════════════════

print(f"\n{'=' * 70}")
print("ЭКСПЕРИМЕНТ 2: Per-column encoding optimization")
print("=" * 70)

# Стратегия кодировок по типу данных:
# - order_id (монотонный int64)       → DELTA_BINARY_PACKED
# - customer_id (случайный int64)     → DICTIONARY
# - product_id (случайный int64)      → DICTIONARY
# - quantity (малый int32, 1-20)       → DICTIONARY
# - price (float64)                    → BYTE_STREAM_SPLIT
# - discount (nullable float64)        → BYTE_STREAM_SPLIT
# - total (float64)                    → BYTE_STREAM_SPLIT
# - status (low-cardinality string)    → DICTIONARY (авто)
# - region (low-cardinality string)    → DICTIONARY (авто)
# - order_date (timestamp-like int64)  → DELTA_BINARY_PACKED
# - ship_date (nullable int64)         → DELTA_BINARY_PACKED

print("\n  Рекомендованные кодировки:")
print("  order_id     → DELTA_BINARY_PACKED (монотонный ID)")
print("  price/total  → BYTE_STREAM_SPLIT (float64, помогает compression)")
print("  status       → DICTIONARY (5 уникальных значений)")
print("  region       → DICTIONARY (6 уникальных значений)")
print("  order_date   → DELTA_BINARY_PACKED (временные метки)")

# Per-column encoding map
column_encodings = {
    "order_id":    "DELTA_BINARY_PACKED",
    "customer_id": "DELTA_BINARY_PACKED",
    "product_id":  "DELTA_BINARY_PACKED",
    "price":       "BYTE_STREAM_SPLIT",
    "discount":    "BYTE_STREAM_SPLIT",
    "total":       "BYTE_STREAM_SPLIT",
    "order_date":  "DELTA_BINARY_PACKED",
    "ship_date":   "DELTA_BINARY_PACKED",
}

# Записываем per-column encoding с разными compression
percolumn_configs = [
    ("percolumn_none.parquet",   "none"),
    ("percolumn_snappy.parquet", "snappy"),
    ("percolumn_zstd.parquet",   "zstd"),
]

percolumn_results = {}
for filename, compression in percolumn_configs:
    size, wtime, _ = write_parquet_and_measure(
        orders, filename,
        compression=compression,
        use_dictionary=True,
        column_encoding=column_encodings,
    )
    percolumn_results[filename] = {"size": size, "write_time": wtime}
    ratio = size / baseline_size
    print(f"  {filename:30s} | {format_size(size):>10s} | write: {wtime:.3f}s | vs baseline: {ratio:.3f}x")

print(f"\n  → Задание: Какая комбинация encoding + compression даёт наименьший размер?")
print(f"  → Задание: Почему BYTE_STREAM_SPLIT + zstd лучше, чем PLAIN + zstd для float?")


# ═══════════════════════════════════════════════════════════════
# Эксперимент 3: Encoding × Compression grid для float колонок
# ═══════════════════════════════════════════════════════════════

print(f"\n{'=' * 70}")
print("ЭКСПЕРИМЕНТ 3: Encoding × Compression grid (float columns)")
print("=" * 70)

float_cols = orders.select(["price", "total"])

grid_encodings = [
    ("plain",  {"use_dictionary": False}),
    ("dict",   {"use_dictionary": True}),
    ("bss",    {"use_dictionary": False, "column_encoding": "BYTE_STREAM_SPLIT"}),
]
grid_compressions = ["none", "snappy", "zstd"]

print(f"\n  {'Encoding':8s} | {'none':>12s} | {'snappy':>12s} | {'zstd':>12s}")
print(f"  {'-'*8}-+-{'-'*12}-+-{'-'*12}-+-{'-'*12}")

grid_results = {}
for enc_name, enc_kwargs in grid_encodings:
    row_sizes = []
    for comp in grid_compressions:
        fname = f"grid_{enc_name}_{comp}.parquet"
        size, wtime, _ = write_parquet_and_measure(
            float_cols, fname, compression=comp, **enc_kwargs)
        grid_results[fname] = {"size": size, "write_time": wtime}
        row_sizes.append(format_size(size))
    print(f"  {enc_name:8s} | {row_sizes[0]:>12s} | {row_sizes[1]:>12s} | {row_sizes[2]:>12s}")

print(f"\n  → Задание: BSS + zstd — почему это часто лучшая комбинация для float?")
print(f"  → Подсказка: BSS разделяет байты IEEE-754 float по позициям.")
print(f"     Старшие байты (экспонента) похожи → zstd сжимает их эффективнее.")


# ═══════════════════════════════════════════════════════════════
# Эксперимент 4: Влияние сортировки на encoding + compression
# ═══════════════════════════════════════════════════════════════

print(f"\n{'=' * 70}")
print("ЭКСПЕРИМЕНТ 4: Sorted vs Unsorted data")
print("=" * 70)

# Сортируем по region → order_date (имитация партиционирования)
sort_indices = pc.sort_indices(orders, sort_keys=[("region", "ascending"),
                                                  ("order_date", "ascending")])
sorted_orders = orders.take(sort_indices)

sorted_configs = [
    ("sorted_default_zstd.parquet",    {"compression": "zstd"}),
    ("sorted_percolumn_zstd.parquet",  {"compression": "zstd", "use_dictionary": True,
                                        "column_encoding": column_encodings}),
]

unsorted_ref = baseline_results["baseline_zstd.parquet"]["size"]
percolumn_ref = percolumn_results["percolumn_zstd.parquet"]["size"]

print(f"\n  {'Config':35s} | {'Unsorted':>10s} | {'Sorted':>10s} | {'Reduction':>10s}")
print(f"  {'-'*35}-+-{'-'*10}-+-{'-'*10}-+-{'-'*10}")

for filename, kwargs in sorted_configs:
    size, wtime, _ = write_parquet_and_measure(sorted_orders, filename, **kwargs)
    if "percolumn" in filename:
        ref = percolumn_ref
    else:
        ref = unsorted_ref
    reduction = (1 - size / ref) * 100
    print(f"  {filename:35s} | {format_size(ref):>10s} | {format_size(size):>10s} | {reduction:>8.1f}%")

# TODO: Попробуйте другие ключи сортировки: status → region, customer_id → order_date
#       Какой ключ даёт наибольшее сжатие? Почему?

# TODO: Установите row_group_size=100_000 и повторите. Как размер row group
#       влияет на эффективность predicate pushdown при сортировке?


# ═══════════════════════════════════════════════════════════════
# Сохраняем результаты
# ═══════════════════════════════════════════════════════════════

all_results = {
    "baseline": {k: {"size_bytes": v["size"], "write_time_s": v["write_time"]}
                 for k, v in baseline_results.items()},
    "per_column_encoding": {k: {"size_bytes": v["size"], "write_time_s": v["write_time"]}
                            for k, v in percolumn_results.items()},
    "encoding_compression_grid": {k: {"size_bytes": v["size"], "write_time_s": v["write_time"]}
                                  for k, v in grid_results.items()},
}

results_path = os.path.join(RESULTS_DIR, "encoding_compression.json")
with open(results_path, "w") as f:
    json.dump(all_results, f, indent=2)

print(f"\n✅ Результаты сохранены: {results_path}")
print(f"   Файлы в {OUTPUT_DIR} — используйте 'ls -lhS' для сортировки по размеру")
