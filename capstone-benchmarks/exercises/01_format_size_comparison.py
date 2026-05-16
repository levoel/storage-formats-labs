"""
Упражнение 1: Сравнение размеров форматов (Format Size Comparison)
===================================================================

Цель: Записать один и тот же датасет (orders — 800K строк) в четыре
колоночных формата — Parquet, ORC, Arrow IPC, Lance — с разными
вариантами сжатия (none, snappy, zstd). Сравнить размеры файлов
и время записи/чтения.

Форматы:
  - Parquet   — де-факто стандарт data lake
  - ORC       — оптимизирован для Hive/Hadoop
  - Arrow IPC — нулевые затраты на десериализацию
  - Lance     — ML-ориентированный колоночный формат

Компрессия: none, snappy, zstd (level 3)

Запуск: python exercises/01_format_size_comparison.py
"""

import os
import time

import pyarrow as pa
import pyarrow.feather as feather
import pyarrow.parquet as pq
import pyarrow.orc as orc
import pyarrow.ipc as ipc
import lance

OUTPUT_DIR = "/app/data/format_comparison"
os.makedirs(OUTPUT_DIR, exist_ok=True)

# ═══════════════════════════════════════════════════════════════
# Загрузка исходных данных
# ═══════════════════════════════════════════════════════════════

SOURCE = "/app/data/orders.arrow"
orders = feather.read_table(SOURCE)
print(f"Загружено: {orders.num_rows:,} строк, {orders.num_columns} колонок\n")


def format_size(size_bytes):
    """Форматируем размер в человекочитаемый вид."""
    if size_bytes >= 1024 * 1024:
        return f"{size_bytes / (1024 * 1024):.2f} MB"
    return f"{size_bytes / 1024:.1f} KB"


def get_path_size(path):
    """Размер файла или директории (рекурсивно)."""
    if os.path.isdir(path):
        return sum(os.path.getsize(os.path.join(dp, fn))
                   for dp, _, fns in os.walk(path) for fn in fns)
    return os.path.getsize(path)


# ═══════════════════════════════════════════════════════════════
# Запись: Parquet (none / snappy / zstd)
# ═══════════════════════════════════════════════════════════════

print("=" * 70)
print("PARQUET — запись с разными алгоритмами сжатия")
print("=" * 70)

parquet_configs = [
    ("parquet_none.parquet",   "none"),
    ("parquet_snappy.parquet", "snappy"),
    ("parquet_zstd.parquet",   "zstd"),
]

parquet_results = {}
for filename, compression in parquet_configs:
    path = os.path.join(OUTPUT_DIR, filename)
    start = time.perf_counter()
    pq.write_table(orders, path, compression=compression)
    write_time = time.perf_counter() - start
    size = os.path.getsize(path)
    parquet_results[filename] = {"size": size, "write_time": write_time}
    print(f"  {filename:30s} | {format_size(size):>10s} | write: {write_time:.3f}s")


# ═══════════════════════════════════════════════════════════════
# Запись: ORC (none / snappy / zstd)
# ═══════════════════════════════════════════════════════════════

print(f"\n{'=' * 70}")
print("ORC — запись с разными алгоритмами сжатия")
print("=" * 70)

# ORC через PyArrow не поддерживает nullable int и ship_date-like колонки
# с null — нужна конвертация. Используем колонки без null для fair comparison.
# TODO: Исследуйте, какие ограничения накладывает PyArrow ORC writer.
#       Сравните поведение при nullable vs non-nullable колонках.

# Убираем nullable колонки для ORC (discount, ship_date)
orc_columns = ["order_id", "customer_id", "product_id", "quantity",
                "price", "total", "status", "region", "order_date"]
orders_orc = orders.select(orc_columns)

orc_configs = [
    ("orc_none.orc",   "UNCOMPRESSED"),
    ("orc_snappy.orc", "SNAPPY"),
    ("orc_zstd.orc",   "ZSTD"),
]

orc_results = {}
for filename, compression in orc_configs:
    path = os.path.join(OUTPUT_DIR, filename)
    start = time.perf_counter()
    orc.write_table(orders_orc, path, compression=compression)
    write_time = time.perf_counter() - start
    size = os.path.getsize(path)
    orc_results[filename] = {"size": size, "write_time": write_time}
    print(f"  {filename:30s} | {format_size(size):>10s} | write: {write_time:.3f}s")

print(f"\n  ⚠ ORC: использовано {len(orc_columns)} колонок (без nullable discount, ship_date)")
print(f"  → Задание: Почему PyArrow ORC writer имеет ограничения с nullable типами?")


# ═══════════════════════════════════════════════════════════════
# Запись: Arrow IPC (none / zstd)
# ═══════════════════════════════════════════════════════════════

print(f"\n{'=' * 70}")
print("ARROW IPC — запись с опциональным сжатием")
print("=" * 70)

# Arrow IPC поддерживает: none, lz4_frame, zstd
arrow_configs = [
    ("arrow_none.arrow",  None),
    ("arrow_zstd.arrow",  "zstd"),
]

arrow_results = {}
for filename, compression in arrow_configs:
    path = os.path.join(OUTPUT_DIR, filename)
    start = time.perf_counter()
    options = None
    if compression:
        options = ipc.IpcWriteOptions(compression=compression)
    with pa.OSFile(path, "wb") as f:
        writer = ipc.new_file(f, orders.schema, options=options)
        writer.write_table(orders)
        writer.close()
    write_time = time.perf_counter() - start
    size = os.path.getsize(path)
    arrow_results[filename] = {"size": size, "write_time": write_time}
    print(f"  {filename:30s} | {format_size(size):>10s} | write: {write_time:.3f}s")

print(f"\n  → Задание: Почему Arrow IPC без сжатия больше Parquet без сжатия?")
print(f"  → Подсказка: Arrow IPC хранит данные в row-group-free формате без encoding.")


# ═══════════════════════════════════════════════════════════════
# Запись: Lance (none / zstd)
# ═══════════════════════════════════════════════════════════════

print(f"\n{'=' * 70}")
print("LANCE — запись датасета")
print("=" * 70)

# Lance не предоставляет прямого выбора compression per-write,
# использует внутреннюю стратегию сжатия
lance_path = os.path.join(OUTPUT_DIR, "orders.lance")
start = time.perf_counter()
ds = lance.write_dataset(orders, lance_path, mode="create")
write_time = time.perf_counter() - start
size = get_path_size(lance_path)
lance_results = {"lance": {"size": size, "write_time": write_time}}
print(f"  {'orders.lance':30s} | {format_size(size):>10s} | write: {write_time:.3f}s")
print(f"  rows: {ds.count_rows():,}")

print(f"\n  → Задание: Lance использует внутреннее сжатие. Сравните размер с Parquet zstd.")
print(f"  → Задание: Изучите содержимое orders.lance/ — что внутри директории?")


# ═══════════════════════════════════════════════════════════════
# Итоговая таблица сравнения
# ═══════════════════════════════════════════════════════════════

print(f"\n\n{'=' * 70}")
print("ИТОГОВАЯ ТАБЛИЦА: размеры файлов")
print("=" * 70)
print(f"  {'Формат':30s} | {'Размер':>10s} | {'Запись':>8s} | {'vs Parquet zstd':>15s}")
print(f"  {'-'*30}-+-{'-'*10}-+-{'-'*8}-+-{'-'*15}")

baseline = parquet_results["parquet_zstd.parquet"]["size"]

all_results = {}
all_results.update(parquet_results)
all_results.update(orc_results)
all_results.update(arrow_results)
all_results.update(lance_results)

for name, data in sorted(all_results.items()):
    ratio = data["size"] / baseline
    print(f"  {name:30s} | {format_size(data['size']):>10s} | {data['write_time']:>6.3f}s | {ratio:>13.2f}x")

# TODO: Добавьте чтение каждого формата и замерьте время десериализации.
#       Какой формат быстрее всего читается? Почему Arrow IPC может быть быстрее?

# TODO: Отсортируйте orders по order_date перед записью. Как изменились размеры?
#       Особенно обратите внимание на Parquet (data page statistics) и ORC (bloom filters).

print(f"\n✅ Файлы сохранены в {OUTPUT_DIR}")
print(f"   Используйте 'ls -lhS {OUTPUT_DIR}' для сортировки по размеру")
