"""
Упражнение 3: Сравнение компрессии ORC
=======================================

Цель: Записать одни и те же данные с разными алгоритмами компрессии
(NONE, ZLIB, SNAPPY, ZSTD), сравнить размеры файлов и скорость чтения.

Запуск: python exercises/03_compression_comparison.py
"""

import pyarrow as pa
import pyarrow.orc as orc
import os
import time
import random

random.seed(42)

OUTPUT_DIR = "/app/data/compression_tests"
os.makedirs(OUTPUT_DIR, exist_ok=True)

NUM_ROWS = 200_000


def generate_test_data():
    """Генерируем данные с разными характеристиками."""
    # Low cardinality строки — хорошо для dictionary
    statuses = ["active", "pending", "completed", "cancelled", "refunded"]
    status_col = [random.choice(statuses) for _ in range(NUM_ROWS)]

    # High cardinality строки
    uuids = [f"uuid-{i:08d}-{random.randint(1000, 9999)}" for i in range(NUM_ROWS)]

    # Monotonic timestamps — хорошо для RLEv2 delta
    base_ts = 1700000000
    timestamps = [base_ts + i for i in range(NUM_ROWS)]

    # Float IoT данные — коррелированные
    temperatures = [20.0 + random.gauss(0, 0.3) for _ in range(NUM_ROWS)]

    # Random integers — слабо сжимаемые
    random_ints = [random.randint(0, 1_000_000) for _ in range(NUM_ROWS)]

    return pa.table({
        "status": pa.array(status_col, type=pa.string()),
        "uuid": pa.array(uuids, type=pa.string()),
        "created_at": pa.array(timestamps, type=pa.int64()),
        "temperature": pa.array(temperatures, type=pa.float64()),
        "random_value": pa.array(random_ints, type=pa.int64()),
    })


def write_with_compression(table):
    """Шаг 1: Записываем с разными алгоритмами компрессии."""
    codecs = ["uncompressed", "zlib", "snappy", "zstd"]

    print("=" * 60)
    print("WRITE WITH DIFFERENT COMPRESSION")
    print("=" * 60)

    files = {}
    for codec in codecs:
        path = os.path.join(OUTPUT_DIR, f"data_{codec}.orc")
        t0 = time.perf_counter()
        orc.write_table(table, path, compression=codec)
        write_time = time.perf_counter() - t0
        size = os.path.getsize(path)
        files[codec] = {"path": path, "size": size, "write_time": write_time}
        print(f"  {codec:15s} | {size:>10,} bytes | {size / 1024:>8.0f} KB | write: {write_time:.3f}s")

    print()
    return files


def read_comparison(files):
    """Шаг 2: Сравниваем скорость чтения."""
    print("=" * 60)
    print("READ SPEED COMPARISON")
    print("=" * 60)

    for codec, info in files.items():
        # Среднее из 3 чтений
        times = []
        for _ in range(3):
            t0 = time.perf_counter()
            table = orc.ORCFile(info["path"]).read()
            times.append(time.perf_counter() - t0)
            del table

        avg_time = sum(times) / len(times)
        throughput = info["size"] / avg_time / 1024 / 1024  # MB/s
        print(f"  {codec:15s} | avg read: {avg_time:.4f}s | {throughput:>6.1f} MB/s")

    print()
    print("  → Задание: Какой codec даёт лучший баланс размера и скорости?")
    print("  → Задание: Почему uncompressed читается не всегда быстрее всех?")


def compression_ratio_analysis(files):
    """Шаг 3: Анализ compression ratio per codec."""
    print("=" * 60)
    print("COMPRESSION RATIO ANALYSIS")
    print("=" * 60)

    base_size = files["uncompressed"]["size"]
    for codec, info in files.items():
        ratio = base_size / info["size"] if info["size"] > 0 else 0
        savings = (1 - info["size"] / base_size) * 100
        print(f"  {codec:15s} | {info['size']:>10,} bytes | ratio: {ratio:.2f}x | savings: {savings:>5.1f}%")

    print()


def per_column_analysis():
    """Шаг 4: Анализ сжимаемости разных типов данных."""
    print("=" * 60)
    print("PER-COLUMN COMPRESSION ANALYSIS")
    print("=" * 60)
    print("  (Writing individual columns with different codecs)")
    print()

    table = generate_test_data()

    for col_name in table.schema.names:
        single_col_table = pa.table({col_name: table.column(col_name)})

        sizes = {}
        for codec in ["uncompressed", "zlib", "snappy", "zstd"]:
            path = os.path.join(OUTPUT_DIR, f"col_{col_name}_{codec}.orc")
            orc.write_table(single_col_table, path, compression=codec)
            sizes[codec] = os.path.getsize(path)

        base = sizes["uncompressed"]
        print(f"  Column '{col_name}':")
        for codec, size in sizes.items():
            ratio = base / size if size > 0 else 0
            print(f"    {codec:15s} | {size:>8,} bytes | ratio: {ratio:.2f}x")
        print()

    print("  → Задание: Какие колонки сжимаются лучше всего? Почему?")
    print("  → Задание: Как тип данных влияет на эффективность компрессии?")
    print("  → Задание: Сравните: status (low cardinality) vs uuid (high cardinality)")


if __name__ == "__main__":
    print(f"Generating {NUM_ROWS:,} test rows...\n")
    table = generate_test_data()

    files = write_with_compression(table)
    read_comparison(files)
    compression_ratio_analysis(files)
    per_column_analysis()
