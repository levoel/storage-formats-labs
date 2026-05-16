"""
Упражнение 4: DuckDB Storage Info — инспекция кодировок
========================================================

Цель: Использовать PRAGMA storage_info для изучения кодировок,
которые DuckDB автоматически выбирает для разных типов данных.

DuckDB кодировки: Constant, Dictionary, BitPacking (FOR), RLE,
                  FSST, Uncompressed, ALP, Chimp, Patas

Запуск: python exercises/04_duckdb_storage_info.py
"""

import duckdb
import os

DATA_DIR = "/app/data"
DB_PATH = os.path.join(DATA_DIR, "encoding_lab.duckdb")

# Удаляем старую БД если есть
if os.path.exists(DB_PATH):
    os.remove(DB_PATH)

con = duckdb.connect(DB_PATH)


def setup_data():
    """Загружаем данные из CSV в DuckDB-таблицу."""
    csv_path = os.path.join(DATA_DIR, "encoding_data.csv")
    con.execute(f"""
        CREATE TABLE encoding_data AS
        SELECT
            low_cardinality_str,
            high_cardinality_str,
            monotonic_ts::BIGINT AS monotonic_ts,
            financial_price::DOUBLE AS financial_price,
            sensor_temperature::DOUBLE AS sensor_temperature,
            boolean_flag::BOOLEAN AS boolean_flag,
            sorted_boolean_flag::BOOLEAN AS sorted_boolean_flag,
            small_int_counter::INTEGER AS small_int_counter,
            CASE WHEN nullable_category = '' THEN NULL ELSE nullable_category END AS nullable_category
        FROM read_csv_auto('{csv_path}')
    """)
    count = con.execute("SELECT COUNT(*) FROM encoding_data").fetchone()[0]
    print(f"✓ Loaded {count:,} rows into encoding_data\n")


def inspect_storage_info():
    """PRAGMA storage_info — основная инспекция."""
    print("=" * 90)
    print("EXPERIMENT 1: DuckDB auto-selected encodings (PRAGMA storage_info)")
    print("=" * 90)

    result = con.execute("PRAGMA storage_info('encoding_data')").fetchall()
    # Columns: row_group_id, column_name, column_id, column_path, segment_id,
    #          segment_type, start, count, compression, stats, has_updates, persistent,
    #          block_id, block_offset

    # Группируем по column_name
    columns = {}
    for row in result:
        col_name = row[1]
        compression = row[8]
        count = row[7]
        if col_name not in columns:
            columns[col_name] = []
        columns[col_name].append({"compression": compression, "count": count})

    print(f"\n  {'Column':28s} | {'Segments':>8s} | Encodings found")
    print(f"  {'-'*28}-+-{'-'*8}-+-{'-'*40}")

    for col_name, segments in sorted(columns.items()):
        encodings = set(s["compression"] for s in segments)
        total_segments = len(segments)
        enc_str = ", ".join(sorted(encodings))
        print(f"  {col_name:28s} | {total_segments:>8d} | {enc_str}")

    print()
    print("  → Задание 1: Какую кодировку DuckDB выбрал для low_cardinality_str? Почему?")
    print("  → Задание 2: Какую кодировку DuckDB выбрал для monotonic_ts (timestamps)?")
    print("  → Задание 3: Что DuckDB использует для financial_price (float64)?")
    print("  → Задание 4: sorted_boolean_flag vs boolean_flag — отличаются ли кодировки?")
    print()


def inspect_constant_encoding():
    """Создаём колонку с одним значением → Constant encoding."""
    print("=" * 90)
    print("EXPERIMENT 2: Constant encoding — колонка с одним значением")
    print("=" * 90)

    con.execute("""
        CREATE TABLE constant_test AS
        SELECT
            42 AS always_42,
            'hello' AS always_hello,
            NULL::INTEGER AS always_null,
            i AS varying_i
        FROM generate_series(1, 100000) t(i)
    """)

    result = con.execute("PRAGMA storage_info('constant_test')").fetchall()
    columns = {}
    for row in result:
        col_name = row[1]
        compression = row[8]
        if col_name not in columns:
            columns[col_name] = set()
        columns[col_name].add(compression)

    print(f"\n  {'Column':20s} | Encoding")
    print(f"  {'-'*20}-+-{'-'*30}")
    for col, encs in sorted(columns.items()):
        print(f"  {col:20s} | {', '.join(sorted(encs))}")

    print()
    print("  → Задание: Сколько байт хранит Constant segment? (1 значение + count)")
    print("  → Задание: Когда DuckDB использует Constant vs Dictionary?")
    print()


def inspect_fsst_encoding():
    """Проверяем FSST для high-cardinality строк."""
    print("=" * 90)
    print("EXPERIMENT 3: FSST encoding for high-cardinality strings")
    print("=" * 90)

    # Считаем размер таблицы
    result = con.execute("""
        SELECT
            column_name,
            compression,
            SUM(count) as total_rows
        FROM pragma_storage_info('encoding_data')
        WHERE column_name IN ('low_cardinality_str', 'high_cardinality_str', 'nullable_category')
        GROUP BY column_name, compression
        ORDER BY column_name, compression
    """).fetchall()

    print(f"\n  {'Column':28s} | {'Encoding':15s} | {'Rows':>10s}")
    print(f"  {'-'*28}-+-{'-'*15}-+-{'-'*10}")
    for row in result:
        print(f"  {row[0]:28s} | {row[1]:15s} | {row[2]:>10,}")

    print()
    print("  → Задание: Использует ли DuckDB FSST для high_cardinality_str?")
    print("  → Задание: Для nullable_category (30% NULL) — какая кодировка?")
    print("  → Задание: Создайте свою таблицу с JSON-like строками и проверьте FSST")
    print()


def experiment_database_size():
    """Сравнение размера БД vs Parquet-файлов."""
    print("=" * 90)
    print("EXPERIMENT 4: DuckDB database size vs Parquet file size")
    print("=" * 90)

    # Принудительно записываем на диск
    con.execute("CHECKPOINT")
    db_size = os.path.getsize(DB_PATH)

    parquet_size = os.path.getsize(os.path.join(DATA_DIR, "encoding_data.parquet"))

    print(f"\n  DuckDB database:  {db_size:>12,} bytes")
    print(f"  Parquet (snappy):  {parquet_size:>12,} bytes")
    print(f"  Ratio DuckDB/Pq: {db_size / max(parquet_size, 1):.2f}x")

    print()
    print("  → Задание: DuckDB меньше или больше Parquet? Почему?")
    print("  → Задание: DuckDB выбирает кодировки per-segment (не per-file). Преимущество?")
    print()


if __name__ == "__main__":
    print(f"DuckDB version: {duckdb.__version__}\n")
    setup_data()
    inspect_storage_info()
    inspect_constant_encoding()
    inspect_fsst_encoding()
    experiment_database_size()

    con.close()
    print("✅ Все эксперименты завершены.")
    print(f"   DuckDB database: {DB_PATH}")
