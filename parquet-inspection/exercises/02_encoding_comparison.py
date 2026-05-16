"""
Упражнение 2: Сравнение кодировок
==================================

Цель: Записать одни и те же данные с разными encodings и compression,
сравнить размеры файлов и скорость чтения.

Запуск: python exercises/02_encoding_comparison.py
"""

import pyarrow as pa
import pyarrow.parquet as pq
import os
import time
import random

random.seed(42)

OUTPUT_DIR = "/app/data/encoding_tests"
os.makedirs(OUTPUT_DIR, exist_ok=True)

NUM_ROWS = 200_000


def generate_test_data():
    """Генерируем данные с разными характеристиками для кодировок."""
    # Low cardinality строки — идеально для dictionary
    statuses = ["active", "pending", "completed", "cancelled", "refunded"]
    status_col = [random.choice(statuses) for _ in range(NUM_ROWS)]

    # High cardinality строки — dictionary fallback
    uuids = [f"uuid-{i:08d}-{random.randint(1000,9999)}" for i in range(NUM_ROWS)]

    # Timestamps с шагом ~1 сек — идеально для delta
    base_ts = 1700000000
    timestamps = [base_ts + i + random.randint(0, 2) for i in range(NUM_ROWS)]

    # Float IoT данные — идеально для BYTE_STREAM_SPLIT
    temperatures = [20.0 + random.gauss(0, 0.3) for _ in range(NUM_ROWS)]

    # Boolean — для RLE
    is_active = [random.random() > 0.3 for _ in range(NUM_ROWS)]

    # Sorted boolean — RLE будет эффективнее
    is_active_sorted = sorted(is_active)

    return pa.table({
        "status": pa.array(status_col, type=pa.string()),
        "uuid": pa.array(uuids, type=pa.string()),
        "timestamp": pa.array(timestamps, type=pa.int64()),
        "temperature": pa.array(temperatures, type=pa.float64()),
        "is_active": pa.array(is_active, type=pa.bool_()),
        "is_active_sorted": pa.array(is_active_sorted, type=pa.bool_()),
    })


def write_and_measure(table, filename, **write_kwargs):
    """Записываем файл и возвращаем размер + время записи."""
    path = os.path.join(OUTPUT_DIR, filename)
    start = time.perf_counter()
    pq.write_table(table, path, **write_kwargs)
    write_time = time.perf_counter() - start
    size = os.path.getsize(path)
    return size, write_time, path


def experiment_dictionary_vs_plain(table):
    """Эксперимент 1: Dictionary vs PLAIN для low/high cardinality."""
    print("=" * 70)
    print("EXPERIMENT 1: Dictionary vs PLAIN encoding")
    print("=" * 70)

    # Извлекаем отдельные колонки для чистоты эксперимента
    low_card = table.select(["status"])
    high_card = table.select(["uuid"])

    configs = [
        ("status_dict.parquet", low_card, {"use_dictionary": True, "compression": "snappy"}),
        ("status_plain.parquet", low_card, {"use_dictionary": False, "compression": "snappy"}),
        ("uuid_dict.parquet", high_card, {"use_dictionary": True, "compression": "snappy"}),
        ("uuid_plain.parquet", high_card, {"use_dictionary": False, "compression": "snappy"}),
    ]

    for filename, data, kwargs in configs:
        size, wtime, path = write_and_measure(data, filename, **kwargs)
        meta = pq.read_metadata(path)
        rg = meta.row_group(0)
        encodings = rg.column(0).encodings
        print(f"  {filename:25s} | {size:>10,} bytes | encodings: {encodings} | write: {wtime:.3f}s")

    print()
    print("  → Задание: Почему dictionary для status даёт выигрыш, а для uuid — нет?")
    print("  → Задание: Проверьте encoding в metadata — произошёл ли dictionary fallback для uuid?")
    print()


def experiment_compression_codecs(table):
    """Эксперимент 2: Сравнение compression кодеков."""
    print("=" * 70)
    print("EXPERIMENT 2: Compression codecs comparison")
    print("=" * 70)

    codecs = ["none", "snappy", "gzip", "zstd", "lz4"]
    for codec in codecs:
        try:
            size, wtime, path = write_and_measure(
                table, f"all_{codec}.parquet",
                compression=codec,
                use_dictionary=True,
            )
            # Измеряем скорость чтения
            start = time.perf_counter()
            _ = pq.read_table(path)
            rtime = time.perf_counter() - start

            print(f"  {codec:10s} | {size:>10,} bytes | write: {wtime:.3f}s | read: {rtime:.3f}s")
        except Exception as e:
            print(f"  {codec:10s} | ERROR: {e}")

    print()
    print("  → Задание: Какой кодек даёт лучший compression ratio?")
    print("  → Задание: Какой кодек самый быстрый на чтение? На запись?")
    print("  → Задание: Вычислите compression ratio для каждого кодека")
    print()


def experiment_sorted_vs_unsorted(table):
    """Эксперимент 3: Влияние сортировки на RLE для boolean."""
    print("=" * 70)
    print("EXPERIMENT 3: Sorted vs Unsorted boolean (RLE efficiency)")
    print("=" * 70)

    unsorted = table.select(["is_active"])
    sorted_col = table.select(["is_active_sorted"])

    size_unsorted, _, _ = write_and_measure(unsorted, "bool_unsorted.parquet", compression="none")
    size_sorted, _, _ = write_and_measure(sorted_col, "bool_sorted.parquet", compression="none")

    print(f"  Unsorted boolean: {size_unsorted:>10,} bytes")
    print(f"  Sorted boolean:   {size_sorted:>10,} bytes")
    print(f"  Ratio:            {size_unsorted / size_sorted:.2f}x")
    print()
    print("  → Задание: Почему отсортированные boolean занимают меньше места?")
    print("  → Задание: Что произойдёт, если использовать compression поверх RLE?")
    print()


if __name__ == "__main__":
    print(f"Generating {NUM_ROWS:,} rows of test data...\n")
    table = generate_test_data()

    experiment_dictionary_vs_plain(table)
    experiment_compression_codecs(table)
    experiment_sorted_vs_unsorted(table)

    print("✅ Все эксперименты завершены. Файлы в", OUTPUT_DIR)
