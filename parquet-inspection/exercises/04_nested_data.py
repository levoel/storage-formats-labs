"""
Упражнение 4: Вложенные данные и Dremel-кодирование
=====================================================

Цель: Записать данные с вложенной структурой (nested fields + arrays),
прочитать metadata, исследовать schema с definition/repetition levels.

Запуск: python exercises/04_nested_data.py
"""

import pyarrow as pa
import pyarrow.parquet as pq

NESTED_PATH = "/app/data/nested_events.parquet"


def inspect_nested_schema():
    """Шаг 1: Изучаем nested schema Parquet-файла."""
    pf = pq.ParquetFile(NESTED_PATH)

    print("=" * 70)
    print("NESTED SCHEMA (Arrow)")
    print("=" * 70)
    print(f"\n{pf.schema_arrow}\n")

    print("Parquet schema (with physical types):")
    print(f"\n{pf.schema}\n")

    print("=" * 70)
    print("SCHEMA TREE (leaf columns)")
    print("=" * 70)
    # Parquet хранит только leaf-колонки — каждый leaf = отдельный column chunk
    metadata = pf.metadata
    rg = metadata.row_group(0)
    for j in range(rg.num_columns):
        col = rg.column(j)
        print(f"  [{j}] {col.path_in_schema:40s} | type: {col.physical_type}")
    print()
    print(f"  → {rg.num_columns} leaf columns (column chunks per row group)")
    print(f"  → Nested groups (payload, items) — не колонки, а контейнеры в schema")
    print()


def inspect_nested_metadata():
    """Шаг 2: Metadata вложенных column chunks."""
    metadata = pq.read_metadata(NESTED_PATH)

    print("=" * 70)
    print("NESTED COLUMN CHUNKS (Row Group 0)")
    print("=" * 70)

    rg = metadata.row_group(0)
    for j in range(rg.num_columns):
        col = rg.column(j)
        print(f"\n  Column {j}: {col.path_in_schema}")
        print(f"    Physical type:      {col.physical_type}")
        print(f"    Encodings:          {col.encodings}")
        print(f"    Compressed size:    {col.total_compressed_size:,} bytes")
        print(f"    Num values:         {col.statistics.num_values if col.is_stats_set else 'N/A'}")
        print(f"    Null count:         {col.statistics.null_count if col.is_stats_set else 'N/A'}")

    print()
    print("  → Задание: Почему null_count для payload.items.list.element.qty > 0?")
    print("  → Задание: Почему num_values для payload.items... больше, чем число записей?")
    print()


def read_nested_data():
    """Шаг 3: Читаем данные и исследуем nested-структуру."""
    table = pq.read_table(NESTED_PATH)

    print("=" * 70)
    print("NESTED DATA SAMPLES")
    print("=" * 70)

    # Первые 5 записей
    for i in range(min(15, table.num_rows)):
        event_id = table.column("event_id")[i].as_py()
        payload = table.column("payload")[i].as_py()

        if payload is None:
            print(f"  [{i:3d}] {event_id} | payload: NULL")
        elif not payload.get("items"):
            print(f"  [{i:3d}] {event_id} | payload.source={payload['source']}, items=[]")
        else:
            items_str = ", ".join(
                f"{it['name']}(qty={it['qty']})" for it in payload["items"]
            )
            print(f"  [{i:3d}] {event_id} | payload.source={payload['source']}, items=[{items_str}]")

    print()
    print("  Типы записей в данных:")
    print("    1) payload = NULL (def level 0 для всех вложенных полей)")
    print("    2) payload defined, items = [] (def level зависит от глубины)")
    print("    3) payload defined, items non-empty, qty = NULL (частичная определённость)")
    print("    4) payload defined, items non-empty, qty defined (полная определённость)")
    print()


def write_custom_nested():
    """Шаг 4: Создаём свою nested-структуру и записываем в Parquet."""
    print("=" * 70)
    print("EXPERIMENT: Write custom nested data")
    print("=" * 70)

    # Определяем schema
    address_type = pa.struct([
        pa.field("city", pa.string()),
        pa.field("zip", pa.string()),  # nullable
    ])

    schema = pa.schema([
        pa.field("user_id", pa.string(), nullable=False),
        pa.field("address", address_type, nullable=True),
        pa.field("tags", pa.list_(pa.string()), nullable=True),
    ])

    # Создаём записи с разными уровнями определённости
    users = pa.table({
        "user_id": ["u1", "u2", "u3", "u4", "u5"],
        "address": [
            {"city": "Moscow", "zip": "101000"},        # address + zip defined
            {"city": "Berlin", "zip": None},             # address defined, zip null
            None,                                         # address null
            {"city": "Tokyo", "zip": "100-0001"},        # address + zip defined
            {"city": "London", "zip": None},             # address defined, zip null
        ],
        "tags": [
            ["admin", "active"],                          # list with 2 elements
            ["user"],                                     # list with 1 element
            None,                                         # list null
            [],                                           # empty list
            ["admin", "moderator", "active"],             # list with 3 elements
        ],
    }, schema=schema)

    output_path = "/app/data/custom_nested.parquet"
    pq.write_table(users, output_path, compression="snappy")

    # Читаем metadata
    meta = pq.read_metadata(output_path)
    rg = meta.row_group(0)

    print(f"\n  Written {users.num_rows} rows to {output_path}")
    print(f"  Leaf columns: {rg.num_columns}")

    for j in range(rg.num_columns):
        col = rg.column(j)
        stats = col.statistics if col.is_stats_set else None
        null_count = stats.null_count if stats else "N/A"
        num_values = stats.num_values if stats else "N/A"
        print(f"    [{j}] {col.path_in_schema:35s} | nulls={null_count}, values={num_values}")

    print()
    print("  → Задание: Вычислите max definition level для address.zip")
    print("    Путь: user (required) → address (optional, +1) → zip (optional, +1) = max_def=2")
    print("  → Задание: Вычислите max repetition level для tags")
    print("    Путь: user (required) → tags (repeated, +1) = max_rep=1")
    print("  → Задание: Какие def/rep пары будет иметь поток значений tags?")
    print("    u1: (0,1,'admin'), (1,1,'active')  — rep=0: new record, rep=1: repeat in list")
    print("    u2: (0,1,'user')")
    print("    u3: (0,0,null)  — tags is null")
    print("    u4: (0,0,null)  — empty list (зависит от реализации)")
    print("    u5: (0,1,'admin'), (1,1,'moderator'), (1,1,'active')")


if __name__ == "__main__":
    inspect_nested_schema()
    inspect_nested_metadata()
    read_nested_data()
    write_custom_nested()
    print("\n✅ Упражнение завершено.")
