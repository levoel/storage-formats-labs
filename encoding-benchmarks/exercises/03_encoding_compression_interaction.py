"""
Упражнение 3: Взаимодействие кодировок и компрессии
====================================================

Цель: Понять, как выбор encoding влияет на эффективность compression.
Encoding подготавливает данные → compression сжимает подготовленные байты.

Гипотеза: BYTE_STREAM_SPLIT + Zstd лучше, чем PLAIN + Zstd для float,
потому что BSS создаёт потоки с повторяющимися паттернами.

Запуск: python exercises/03_encoding_compression_interaction.py
"""

import pyarrow as pa
import pyarrow.parquet as pq
import os
import time

OUTPUT_DIR = "/app/data/interaction_tests"
os.makedirs(OUTPUT_DIR, exist_ok=True)

SOURCE = "/app/data/encoding_data.parquet"
full_table = pq.read_table(SOURCE)
print(f"Loaded {full_table.num_rows:,} rows\n")


def write_measure(table, filename, **kwargs):
    """Записать и измерить."""
    path = os.path.join(OUTPUT_DIR, filename)
    start = time.perf_counter()
    pq.write_table(table, path, **kwargs)
    wtime = time.perf_counter() - start
    size = os.path.getsize(path)

    start = time.perf_counter()
    _ = pq.read_table(path)
    rtime = time.perf_counter() - start

    return size, wtime, rtime


def experiment_float_encoding_x_compression():
    """Float: PLAIN vs BYTE_STREAM_SPLIT × compression codecs."""
    print("=" * 80)
    print("EXPERIMENT 1: Float encoding × compression interaction")
    print("=" * 80)

    price_col = full_table.select(["financial_price"])
    temp_col = full_table.select(["sensor_temperature"])

    print("\n  --- financial_price (decimal-like: 49.95, 100.00) ---")
    print(f"  {'Config':35s} | {'Size':>10s} | {'Write':>7s} | {'Read':>7s}")
    print(f"  {'-'*35}-+-{'-'*10}-+-{'-'*7}-+-{'-'*7}")

    for encoding_name, enc_kwargs in [
        ("PLAIN", {"use_dictionary": False}),
        ("BYTE_STREAM_SPLIT", {"use_dictionary": False, "column_encoding": "BYTE_STREAM_SPLIT"}),
        ("DICTIONARY", {"use_dictionary": True}),
    ]:
        for codec in ["none", "snappy", "zstd"]:
            label = f"{encoding_name} + {codec}"
            fname = f"price_{encoding_name.lower()}_{codec}.parquet"
            size, wt, rt = write_measure(price_col, fname, compression=codec, **enc_kwargs)
            print(f"  {label:35s} | {size:>8,} B | {wt:>5.3f}s | {rt:>5.3f}s")

    print("\n  --- sensor_temperature (IoT: 22.501, 22.498, ...) ---")
    print(f"  {'Config':35s} | {'Size':>10s} | {'Write':>7s} | {'Read':>7s}")
    print(f"  {'-'*35}-+-{'-'*10}-+-{'-'*7}-+-{'-'*7}")

    for encoding_name, enc_kwargs in [
        ("PLAIN", {"use_dictionary": False}),
        ("BYTE_STREAM_SPLIT", {"use_dictionary": False, "column_encoding": "BYTE_STREAM_SPLIT"}),
    ]:
        for codec in ["none", "snappy", "zstd"]:
            label = f"{encoding_name} + {codec}"
            fname = f"temp_{encoding_name.lower()}_{codec}.parquet"
            size, wt, rt = write_measure(temp_col, fname, compression=codec, **enc_kwargs)
            print(f"  {label:35s} | {size:>8,} B | {wt:>5.3f}s | {rt:>5.3f}s")

    print()
    print("  → Задание: Для какого типа float BSS + Zstd даёт наибольший выигрыш?")
    print("  → Задание: Почему BSS + none ≈ PLAIN + none? (hint: BSS не сжимает, а реорганизует)")
    print("  → Задание: Вычислите: BSS + Zstd ratio vs PLAIN + Zstd ratio для обоих столбцов")
    print()


def experiment_dict_x_compression():
    """Dictionary × compression: synergy или redundancy?"""
    print("=" * 80)
    print("EXPERIMENT 2: Dictionary encoding × compression synergy")
    print("=" * 80)

    low_card = full_table.select(["low_cardinality_str"])
    high_card = full_table.select(["high_cardinality_str"])

    print("\n  --- low_cardinality_str (6 unique) ---")
    print(f"  {'Config':30s} | {'Size':>10s}")
    print(f"  {'-'*30}-+-{'-'*10}")

    for use_dict in [True, False]:
        for codec in ["none", "snappy", "zstd"]:
            dict_label = "DICT" if use_dict else "PLAIN"
            label = f"{dict_label} + {codec}"
            fname = f"lowcard_{dict_label.lower()}_{codec}.parquet"
            size, _, _ = write_measure(low_card, fname, compression=codec, use_dictionary=use_dict)
            print(f"  {label:30s} | {size:>8,} B")

    print("\n  --- high_cardinality_str (400K unique) ---")
    print(f"  {'Config':30s} | {'Size':>10s}")
    print(f"  {'-'*30}-+-{'-'*10}")

    for use_dict in [True, False]:
        for codec in ["none", "snappy", "zstd"]:
            dict_label = "DICT" if use_dict else "PLAIN"
            label = f"{dict_label} + {codec}"
            fname = f"highcard_{dict_label.lower()}_{codec}.parquet"
            size, _, _ = write_measure(high_card, fname, compression=codec, use_dictionary=use_dict)
            print(f"  {label:30s} | {size:>8,} B")

    print()
    print("  → Задание: Для low-cardinality: DICT+none vs PLAIN+zstd — кто меньше?")
    print("  → Задание: Для high-cardinality: DICT+zstd vs PLAIN+zstd — есть ли разница?")
    print("  → Задание: Вывод: encoding заменяет compression или дополняет?")
    print()


if __name__ == "__main__":
    experiment_float_encoding_x_compression()
    experiment_dict_x_compression()
    print("✅ Все эксперименты завершены. Файлы в", OUTPUT_DIR)
