"""
Упражнение 2: Сравнение алгоритмов компрессии
==============================================

Цель: Сравнить Snappy, LZ4, Zstd (levels 1,3,9,19), GZIP
по размеру файла, скорости записи и скорости чтения.

Запуск: python exercises/02_compression_comparison.py
"""

import pyarrow as pa
import pyarrow.parquet as pq
import os
import time

OUTPUT_DIR = "/app/data/compression_tests"
os.makedirs(OUTPUT_DIR, exist_ok=True)

SOURCE = "/app/data/encoding_data.parquet"
table = pq.read_table(SOURCE)
print(f"Loaded {table.num_rows:,} rows, {table.num_columns} columns")

# Размер несжатых данных для baseline
baseline_path = os.path.join(OUTPUT_DIR, "baseline_none.parquet")
pq.write_table(table, baseline_path, compression="none", use_dictionary=True)
baseline_size = os.path.getsize(baseline_path)
print(f"Baseline (no compression): {baseline_size:,} bytes\n")


def benchmark_codec(table, codec, codec_label=None, **extra_kwargs):
    """Бенчмарк одного кодека: write size, write time, read time."""
    label = codec_label or codec
    path = os.path.join(OUTPUT_DIR, f"all_{label}.parquet")

    try:
        # Write
        start = time.perf_counter()
        pq.write_table(table, path, compression=codec, use_dictionary=True, **extra_kwargs)
        write_time = time.perf_counter() - start
        size = os.path.getsize(path)

        # Read (3 iterations, best of 3)
        read_times = []
        for _ in range(3):
            start = time.perf_counter()
            _ = pq.read_table(path)
            read_times.append(time.perf_counter() - start)
        read_time = min(read_times)

        ratio = baseline_size / max(size, 1)
        return label, size, ratio, write_time, read_time
    except Exception as e:
        return label, 0, 0, 0, 0


def main():
    codecs = [
        ("none", "none"),
        ("snappy", "snappy"),
        ("lz4", "lz4"),
        ("gzip", "gzip"),
        ("zstd", "zstd_default"),
    ]

    # Zstd с разными уровнями
    zstd_levels = [1, 3, 9, 19]

    print("=" * 80)
    print("EXPERIMENT: Compression codec comparison (dictionary encoding ON)")
    print("=" * 80)
    print(f"\n  {'Codec':18s} | {'Size':>12s} | {'Ratio':>6s} | {'Write':>7s} | {'Read':>7s}")
    print(f"  {'-'*18}-+-{'-'*12}-+-{'-'*6}-+-{'-'*7}-+-{'-'*7}")

    results = []

    # Стандартные кодеки
    for codec, label in codecs:
        r = benchmark_codec(table, codec, label)
        results.append(r)
        lbl, size, ratio, wt, rt = r
        print(f"  {lbl:18s} | {size:>10,} B | {ratio:>5.2f}x | {wt:>5.3f}s | {rt:>5.3f}s")

    # Zstd levels
    for level in zstd_levels:
        r = benchmark_codec(table, {"zstd": {"compression_level": level}}, f"zstd_level_{level}")
        results.append(r)
        lbl, size, ratio, wt, rt = r
        print(f"  {lbl:18s} | {size:>10,} B | {ratio:>5.2f}x | {wt:>5.3f}s | {rt:>5.3f}s")

    print()
    print("  → Задание 1: Какой кодек даёт лучший compression ratio?")
    print("  → Задание 2: Какой кодек самый быстрый на чтение? Почему?")
    print("  → Задание 3: Zstd level 1 vs level 19: ratio difference vs write time difference.")
    print("  → Задание 4: Для S3 (100 MB/s bandwidth): вычислите total_time = size/bandwidth + read_time.")
    print("     Какой кодек оптимален для cloud storage?")
    print()

    # Эксперимент 2: Compression без dictionary
    print("=" * 80)
    print("EXPERIMENT 2: Compression WITHOUT dictionary encoding")
    print("=" * 80)

    print(f"\n  {'Codec':18s} | {'With Dict':>12s} | {'No Dict':>12s} | {'Dict Gain':>10s}")
    print(f"  {'-'*18}-+-{'-'*12}-+-{'-'*12}-+-{'-'*10}")

    for codec in ["none", "snappy", "zstd"]:
        path_dict = os.path.join(OUTPUT_DIR, f"dict_{codec}.parquet")
        path_nodict = os.path.join(OUTPUT_DIR, f"nodict_{codec}.parquet")

        pq.write_table(table, path_dict, compression=codec, use_dictionary=True)
        pq.write_table(table, path_nodict, compression=codec, use_dictionary=False)

        size_dict = os.path.getsize(path_dict)
        size_nodict = os.path.getsize(path_nodict)
        gain = size_nodict / max(size_dict, 1)

        print(f"  {codec:18s} | {size_dict:>10,} B | {size_nodict:>10,} B | {gain:>8.2f}x")

    print()
    print("  → Задание: Когда dictionary + compression лучше, чем compression alone?")
    print("  → Задание: Для high-cardinality строк — dictionary + zstd vs plain + zstd?")
    print()


if __name__ == "__main__":
    main()
    print("✅ Все эксперименты завершены. Файлы в", OUTPUT_DIR)
