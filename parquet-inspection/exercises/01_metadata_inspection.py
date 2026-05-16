"""
Упражнение 1: Инспекция метаданных Parquet
===========================================

Цель: Научиться читать metadata Parquet-файла через PyArrow —
file metadata, row group metadata, column chunk metadata, statistics.

Запуск: python exercises/01_metadata_inspection.py
"""

import pyarrow.parquet as pq

DATA_PATH = "/app/data/orders.parquet"


def inspect_file_metadata():
    """Шаг 1: Читаем FileMetaData без загрузки данных."""
    metadata = pq.read_metadata(DATA_PATH)

    print("=" * 60)
    print("FILE METADATA")
    print("=" * 60)
    print(f"  Format version:   {metadata.format_version}")
    print(f"  Created by:       {metadata.created_by}")
    print(f"  Num rows:         {metadata.num_rows:,}")
    print(f"  Num row groups:   {metadata.num_row_groups}")
    print(f"  Num columns:      {metadata.num_columns}")
    print(f"  Serialized size:  {metadata.serialized_size:,} bytes")
    print()

    # Задание: Вычислите средний размер metadata на один row group
    avg_meta_per_rg = metadata.serialized_size / metadata.num_row_groups
    print(f"  → Avg metadata per RG: {avg_meta_per_rg:.0f} bytes")
    print()


def inspect_schema():
    """Шаг 2: Читаем schema — типы, имена, logical types."""
    pf = pq.ParquetFile(DATA_PATH)
    schema = pf.schema_arrow

    print("=" * 60)
    print("SCHEMA (Arrow)")
    print("=" * 60)
    for i, field in enumerate(schema):
        print(f"  [{i}] {field.name}: {field.type}")
    print()


def inspect_row_groups():
    """Шаг 3: Исследуем каждый row group — размеры, количество строк."""
    metadata = pq.read_metadata(DATA_PATH)

    print("=" * 60)
    print("ROW GROUPS")
    print("=" * 60)
    for i in range(metadata.num_row_groups):
        rg = metadata.row_group(i)
        print(f"  Row Group {i}:")
        print(f"    Num rows:            {rg.num_rows:,}")
        print(f"    Total byte size:     {rg.total_byte_size:,} bytes ({rg.total_byte_size / 1024 / 1024:.2f} MB)")
        print(f"    Num columns:         {rg.num_columns}")
        print()


def inspect_column_chunks():
    """Шаг 4: Исследуем column chunks — encoding, compression, statistics."""
    metadata = pq.read_metadata(DATA_PATH)

    print("=" * 60)
    print("COLUMN CHUNKS (Row Group 0)")
    print("=" * 60)

    rg = metadata.row_group(0)
    for j in range(rg.num_columns):
        col = rg.column(j)
        print(f"  Column {j}: {col.path_in_schema}")
        print(f"    Physical type:      {col.physical_type}")
        print(f"    Encodings:          {col.encodings}")
        print(f"    Compression:        {col.compression}")
        print(f"    Compressed size:    {col.total_compressed_size:,} bytes")
        print(f"    Uncompressed size:  {col.total_uncompressed_size:,} bytes")
        compression_ratio = col.total_uncompressed_size / col.total_compressed_size if col.total_compressed_size > 0 else 0
        print(f"    Compression ratio:  {compression_ratio:.2f}x")

        # Statistics
        if col.is_stats_set:
            stats = col.statistics
            print(f"    Statistics:")
            print(f"      Min:        {stats.min}")
            print(f"      Max:        {stats.max}")
            print(f"      Null count: {stats.null_count}")
            print(f"      Num values: {stats.num_values}")
            print(f"      Has min/max: {stats.has_min_max}")
        else:
            print(f"    Statistics: NOT SET")
        print()


def compare_compression():
    """Шаг 5: Сравниваем размеры файлов с разной компрессией."""
    import os

    files = {
        "Snappy + Dictionary": "/app/data/orders.parquet",
        "Zstd + Dictionary": "/app/data/orders_zstd.parquet",
        "Snappy + PLAIN": "/app/data/orders_plain.parquet",
        "Snappy + Small RG": "/app/data/orders_small_rg.parquet",
    }

    print("=" * 60)
    print("FILE SIZE COMPARISON")
    print("=" * 60)
    for label, path in files.items():
        size = os.path.getsize(path)
        meta = pq.read_metadata(path)
        print(f"  {label:25s} | {size:>10,} bytes | {meta.num_row_groups:>4} RGs | {size / 1024:.0f} KB")
    print()

    # Задание: Какой файл самый маленький? Почему?
    print("  → Задание: Объясните разницу в размерах между Snappy+Dictionary и Snappy+PLAIN")
    print("  → Задание: Почему файл с маленькими RG больше файла со стандартными RG?")


if __name__ == "__main__":
    inspect_file_metadata()
    inspect_schema()
    inspect_row_groups()
    inspect_column_chunks()
    compare_compression()
