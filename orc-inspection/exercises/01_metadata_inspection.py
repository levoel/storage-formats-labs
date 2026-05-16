"""
Упражнение 1: Инспекция метаданных ORC
=======================================

Цель: Научиться читать metadata ORC-файла через PyArrow —
schema, количество stripes, количество строк, compression.

Запуск: python exercises/01_metadata_inspection.py
"""

import pyarrow.orc as orc

DATA_PATH = "/app/data/orders.orc"


def inspect_file_metadata():
    """Шаг 1: Открываем ORC-файл и читаем базовые metadata."""
    orc_file = orc.ORCFile(DATA_PATH)

    print("=" * 60)
    print("ORC FILE METADATA")
    print("=" * 60)
    print(f"  Number of stripes:  {orc_file.nstripes}")
    print(f"  Number of rows:     {orc_file.nrows:,}")
    print(f"  Compression:        {orc_file.compression}")
    print(f"  Compression size:   {orc_file.compression_size:,} bytes")
    print(f"  File format version: {orc_file.file_version}")
    print(f"  Writer version:     {orc_file.writer_version}")
    print(f"  Row index stride:   {orc_file.row_index_stride:,}")
    print(f"  Number of columns:  {orc_file.ncolumns}")
    print()

    # Задание: Вычислите средние строки per stripe
    avg_rows_per_stripe = orc_file.nrows / orc_file.nstripes
    print(f"  → Avg rows per stripe: {avg_rows_per_stripe:,.0f}")
    print()


def inspect_schema():
    """Шаг 2: Читаем schema — маппинг ORC types → Arrow types."""
    orc_file = orc.ORCFile(DATA_PATH)
    schema = orc_file.schema

    print("=" * 60)
    print("SCHEMA (Arrow representation)")
    print("=" * 60)
    for i, field in enumerate(schema):
        print(f"  [{i}] {field.name}: {field.type}")
    print()

    # Задание: Сколько column IDs в type tree?
    # (root struct + каждое поле)
    print(f"  → Top-level fields: {len(schema)}")
    print(f"  → Type tree column IDs: {len(schema) + 1} (root struct = ID 0)")
    print()


def inspect_stripes():
    """Шаг 3: Читаем каждый stripe — количество строк, размер."""
    orc_file = orc.ORCFile(DATA_PATH)

    print("=" * 60)
    print("STRIPE DETAILS")
    print("=" * 60)
    for i in range(orc_file.nstripes):
        stripe = orc_file.read_stripe(i)
        print(f"  Stripe {i}:")
        print(f"    Num rows:     {stripe.num_rows:,}")
        print(f"    Num columns:  {stripe.num_columns}")
        # Arrow RecordBatch — можно получить размер в памяти
        total_bytes = sum(col.nbytes for col in stripe.columns)
        print(f"    Arrow bytes:  {total_bytes:,} bytes ({total_bytes / 1024 / 1024:.2f} MB)")
        print()

    # Задание: Все stripes одинакового размера? Почему?
    print("  → Задание: Сравните num_rows между stripes.")
    print("  → Задание: Как ORC writer определяет границу stripe?")


def inspect_column_statistics():
    """Шаг 4: Column statistics через чтение stripe данных."""
    orc_file = orc.ORCFile(DATA_PATH)

    print("=" * 60)
    print("COLUMN DATA PREVIEW (Stripe 0)")
    print("=" * 60)

    stripe0 = orc_file.read_stripe(0)
    schema = orc_file.schema

    for i, field in enumerate(schema):
        col = stripe0.column(i)
        null_count = col.null_count
        print(f"  Column '{field.name}' ({field.type}):")
        print(f"    Null count: {null_count}")
        print(f"    Length:     {len(col)}")

        # Для числовых колонок — показываем min/max из данных
        if hasattr(col, 'to_pylist'):
            values = [v for v in col.to_pylist() if v is not None]
            if values and isinstance(values[0], (int, float)):
                print(f"    Min value:  {min(values)}")
                print(f"    Max value:  {max(values)}")
        print()


def compare_with_duckdb():
    """Шаг 5: Читаем ORC через DuckDB — сравниваем подход."""
    import duckdb

    print("=" * 60)
    print("DUCKDB ORC READING")
    print("=" * 60)

    con = duckdb.connect()

    # DuckDB может читать ORC файлы
    result = con.execute(f"""
        SELECT COUNT(*) as total_rows,
               MIN(amount) as min_amount,
               MAX(amount) as max_amount,
               COUNT(DISTINCT status) as unique_statuses
        FROM read_orc_auto('{DATA_PATH}')
    """).fetchone()

    print(f"  Total rows:       {result[0]:,}")
    print(f"  Min amount:       {result[1]:.2f}")
    print(f"  Max amount:       {result[2]:.2f}")
    print(f"  Unique statuses:  {result[3]}")
    print()

    # Задание: Как DuckDB читает ORC? (через Arrow bridge)
    print("  → Задание: DuckDB использует pyarrow.orc под капотом.")
    print("  → Задание: Сравните время: DuckDB query vs pyarrow.orc.read()")


if __name__ == "__main__":
    inspect_file_metadata()
    inspect_schema()
    inspect_stripes()
    inspect_column_statistics()
    compare_with_duckdb()
