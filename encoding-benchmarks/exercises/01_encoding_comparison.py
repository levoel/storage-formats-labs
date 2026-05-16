"""
Упражнение 1: Сравнение кодировок (Encoding Comparison)
========================================================

Цель: Записать одни и те же данные с разными Parquet-кодировками,
сравнить размеры файлов и понять, когда каждая кодировка эффективна.

Кодировки: PLAIN, DICTIONARY (RLE_DICTIONARY), DELTA_BINARY_PACKED,
           BYTE_STREAM_SPLIT, DELTA_BYTE_ARRAY, DELTA_LENGTH_BYTE_ARRAY

Запуск: python exercises/01_encoding_comparison.py
"""

import pyarrow as pa
import pyarrow.parquet as pq
import os
import time

OUTPUT_DIR = "/app/data/encoding_tests"
os.makedirs(OUTPUT_DIR, exist_ok=True)

# Загружаем подготовленные данные
SOURCE = "/app/data/encoding_data.parquet"
full_table = pq.read_table(SOURCE)
print(f"Loaded {full_table.num_rows:,} rows, {full_table.num_columns} columns\n")


def write_and_measure(table, filename, **kwargs):
    """Записываем Parquet и возвращаем размер + время + metadata."""
    path = os.path.join(OUTPUT_DIR, filename)
    start = time.perf_counter()
    pq.write_table(table, path, **kwargs)
    write_time = time.perf_counter() - start
    size = os.path.getsize(path)
    meta = pq.read_metadata(path)
    encodings = meta.row_group(0).column(0).encodings
    return size, write_time, encodings, path


def experiment_string_encodings():
    """Эксперимент 1: Кодировки для строковых колонок."""
    print("=" * 70)
    print("EXPERIMENT 1: String column encodings")
    print("=" * 70)

    # Low cardinality (6 unique) — dictionary должен выигрывать
    low_card = full_table.select(["low_cardinality_str"])
    # High cardinality (400K unique) — dictionary fallback
    high_card = full_table.select(["high_cardinality_str"])

    configs = [
        ("low_dict.parquet", low_card, {"use_dictionary": True, "compression": "none"}),
        ("low_plain.parquet", low_card, {"use_dictionary": False, "compression": "none"}),
        ("low_delta_ba.parquet", low_card, {"use_dictionary": False, "compression": "none",
                                            "column_encoding": "DELTA_BYTE_ARRAY"}),
        ("high_dict.parquet", high_card, {"use_dictionary": True, "compression": "none"}),
        ("high_plain.parquet", high_card, {"use_dictionary": False, "compression": "none"}),
        ("high_delta_len.parquet", high_card, {"use_dictionary": False, "compression": "none",
                                               "column_encoding": "DELTA_LENGTH_BYTE_ARRAY"}),
    ]

    print(f"\n  {'File':30s} | {'Size':>12s} | {'Write':>7s} | Encodings")
    print(f"  {'-'*30}-+-{'-'*12}-+-{'-'*7}-+-{'-'*30}")
    for filename, data, kwargs in configs:
        size, wtime, enc, _ = write_and_measure(data, filename, **kwargs)
        print(f"  {filename:30s} | {size:>10,} B | {wtime:>5.3f}s | {enc}")

    print()
    print("  → Задание: Почему dictionary для low-cardinality в 5-10x меньше, чем PLAIN?")
    print("  → Задание: Что произошло с dictionary для high-cardinality? Проверьте encodings.")
    print("  → Задание: Когда DELTA_BYTE_ARRAY лучше PLAIN? Попробуйте отсортировать данные.")
    print()


def experiment_numeric_encodings():
    """Эксперимент 2: Кодировки для числовых колонок."""
    print("=" * 70)
    print("EXPERIMENT 2: Numeric column encodings")
    print("=" * 70)

    # Timestamps — delta encoding
    ts_col = full_table.select(["monotonic_ts"])
    # Financial prices — BYTE_STREAM_SPLIT
    price_col = full_table.select(["financial_price"])
    # Small integers — FOR + BitPacking (через dictionary или plain)
    int_col = full_table.select(["small_int_counter"])

    configs = [
        ("ts_plain.parquet", ts_col, {"use_dictionary": False, "compression": "none"}),
        ("ts_delta.parquet", ts_col, {"use_dictionary": False, "compression": "none",
                                      "column_encoding": "DELTA_BINARY_PACKED"}),
        ("price_plain.parquet", price_col, {"use_dictionary": False, "compression": "none"}),
        ("price_bss.parquet", price_col, {"use_dictionary": False, "compression": "none",
                                          "column_encoding": "BYTE_STREAM_SPLIT"}),
        ("int_plain.parquet", int_col, {"use_dictionary": False, "compression": "none"}),
        ("int_dict.parquet", int_col, {"use_dictionary": True, "compression": "none"}),
    ]

    print(f"\n  {'File':25s} | {'Size':>12s} | {'Write':>7s} | Encodings")
    print(f"  {'-'*25}-+-{'-'*12}-+-{'-'*7}-+-{'-'*30}")
    for filename, data, kwargs in configs:
        size, wtime, enc, _ = write_and_measure(data, filename, **kwargs)
        print(f"  {filename:25s} | {size:>10,} B | {wtime:>5.3f}s | {enc}")

    print()
    print("  → Задание: Вычислите бит/значение для каждого файла: size * 8 / num_rows")
    print("  → Задание: DELTA для timestamps — сколько бит на дельту? (дельты = 0,1,2)")
    print("  → Задание: Почему BYTE_STREAM_SPLIT для price не лучше PLAIN без compression?")
    print("     Подсказка: BSS помогает алгоритмам компрессии. Добавьте compression='zstd'.")
    print()


def experiment_boolean_rle():
    """Эксперимент 3: RLE для boolean — влияние сортировки."""
    print("=" * 70)
    print("EXPERIMENT 3: Boolean RLE — sorted vs unsorted")
    print("=" * 70)

    unsorted = full_table.select(["boolean_flag"])
    sorted_col = full_table.select(["sorted_boolean_flag"])

    size_unsorted, _, _, _ = write_and_measure(unsorted, "bool_unsorted.parquet", compression="none")
    size_sorted, _, _, _ = write_and_measure(sorted_col, "bool_sorted.parquet", compression="none")

    print(f"\n  Unsorted boolean (90% TRUE): {size_unsorted:>10,} bytes")
    print(f"  Sorted boolean:              {size_sorted:>10,} bytes")
    print(f"  Ratio:                        {size_unsorted / max(size_sorted, 1):.1f}x")

    print()
    print("  → Задание: Почему отсортированные boolean в 10-100x компактнее?")
    print("  → Задание: Рассчитайте теоретический размер: sorted = 2 RLE-серии × ~4 байта")
    print("  → Задание: Что произойдёт при 50/50 TRUE/FALSE без сортировки?")
    print()


if __name__ == "__main__":
    experiment_string_encodings()
    experiment_numeric_encodings()
    experiment_boolean_rle()
    print("✅ Все эксперименты завершены. Файлы в", OUTPUT_DIR)
