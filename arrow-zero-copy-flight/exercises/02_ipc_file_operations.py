"""
Упражнение 2: IPC File и Stream операции
=========================================

Цель: Научиться работать с Arrow IPC форматом — читать/писать
IPC file и stream, memory-mapped доступ, выборка столбцов, сравнение.

Запуск: python exercises/02_ipc_file_operations.py
"""

import pyarrow as pa
import pyarrow.ipc as ipc
import os
import time


DATA_DIR = "/app/data"


def read_ipc_file():
    """Шаг 1: Чтение IPC file format."""
    path = os.path.join(DATA_DIR, "mixed_types.arrow")

    print("=" * 60)
    print("IPC FILE FORMAT — READ")
    print("=" * 60)

    reader = ipc.open_file(path)
    print(f"  Schema: {reader.schema}")
    print(f"  Num record batches: {reader.num_record_batches}")
    print()

    # Читаем по batch
    for i in range(reader.num_record_batches):
        batch = reader.get_batch(i)
        print(f"  Batch {i}: {batch.num_rows} rows, {batch.num_columns} columns")
        print(f"    Memory: {batch.nbytes:,} bytes")

    # Или всё сразу как Table
    table = reader.read_all()
    print(f"\n  Total table: {table.num_rows} rows, {table.nbytes:,} bytes")
    print()


def read_ipc_stream():
    """Шаг 2: Чтение IPC stream format."""
    path = os.path.join(DATA_DIR, "mixed_types_stream.arrows")

    print("=" * 60)
    print("IPC STREAM FORMAT — READ")
    print("=" * 60)

    reader = ipc.open_stream(path)
    print(f"  Schema: {reader.schema}")
    print()

    # Stream reader — итеративное чтение batch за batch
    batch_num = 0
    total_rows = 0
    for batch in reader:
        total_rows += batch.num_rows
        print(f"  Batch {batch_num}: {batch.num_rows} rows")
        batch_num += 1

    print(f"\n  Total: {total_rows} rows across {batch_num} batches")
    print()


def compare_file_vs_stream():
    """Шаг 3: Сравнение IPC file vs stream форматов."""
    file_path = os.path.join(DATA_DIR, "mixed_types.arrow")
    stream_path = os.path.join(DATA_DIR, "mixed_types_stream.arrows")

    file_size = os.path.getsize(file_path)
    stream_size = os.path.getsize(stream_path)

    print("=" * 60)
    print("IPC FILE vs STREAM — COMPARISON")
    print("=" * 60)
    print(f"  IPC File size:   {file_size:>10,} bytes")
    print(f"  IPC Stream size: {stream_size:>10,} bytes")
    print(f"  Difference:      {file_size - stream_size:>+10,} bytes")
    print()
    print("  File format:")
    print("    ✓ Magic ('ARROW1') + footer с schema + batch offsets")
    print("    ✓ Random access — можно прочитать batch N без чтения 0..N-1")
    print("    ✓ Footer позволяет memory-mapped access")
    print()
    print("  Stream format:")
    print("    ✓ Schema message → batch messages → EOS marker")
    print("    ✓ Sequential access only — batch за batch")
    print("    ✓ Подходит для сетевой передачи (pipe, gRPC)")
    print()


def memory_mapped_access():
    """Шаг 4: Memory-mapped IPC file — данные не копируются в RAM."""
    path = os.path.join(DATA_DIR, "mixed_types.arrow")

    print("=" * 60)
    print("MEMORY-MAPPED IPC FILE")
    print("=" * 60)

    # Обычное чтение: данные копируются в пользовательскую память
    allocated_before = pa.total_allocated_bytes()
    reader_regular = ipc.open_file(path)
    table_regular = reader_regular.read_all()
    allocated_after_regular = pa.total_allocated_bytes()
    regular_alloc = allocated_after_regular - allocated_before
    del table_regular

    # Memory-mapped: ядро ОС мапит файл в адресное пространство
    allocated_before = pa.total_allocated_bytes()
    mmap = pa.memory_map(path, "r")
    reader_mmap = ipc.open_file(mmap)
    table_mmap = reader_mmap.read_all()
    allocated_after_mmap = pa.total_allocated_bytes()
    mmap_alloc = allocated_after_mmap - allocated_before

    print(f"  Regular read allocation: {regular_alloc:>10,} bytes")
    print(f"  Memory-mapped allocation: {mmap_alloc:>10,} bytes")
    print(f"  Savings: {regular_alloc - mmap_alloc:>+10,} bytes")
    print()
    print("  → Memory-mapped file: ОС загружает страницы по требованию (demand paging)")
    print("  → Не требует дополнительной копии в user space")
    print(f"  → Table всё ещё доступна: {table_mmap.num_rows} rows")

    del table_mmap
    mmap.close()
    print()


def column_selection():
    """Шаг 5: Чтение отдельных столбцов из IPC file."""
    path = os.path.join(DATA_DIR, "mixed_types.arrow")

    print("=" * 60)
    print("COLUMN SELECTION")
    print("=" * 60)

    # Полное чтение
    t0 = time.perf_counter()
    reader = ipc.open_file(path)
    full_table = reader.read_all()
    t_full = time.perf_counter() - t0

    # Только 2 столбца
    t0 = time.perf_counter()
    reader2 = ipc.open_file(path)
    partial_table = reader2.read_all().select(["id", "score"])
    t_partial = time.perf_counter() - t0

    print(f"  Full table:    {full_table.num_columns} columns, {full_table.nbytes:>10,} bytes, {t_full*1000:.1f} ms")
    print(f"  Partial (2 col): {partial_table.num_columns} columns, {partial_table.nbytes:>10,} bytes, {t_partial*1000:.1f} ms")
    print(f"  Memory saved:  {full_table.nbytes - partial_table.nbytes:>10,} bytes")
    print()
    print("  ⚠ IPC file не поддерживает column pruning при чтении")
    print("  → Все столбцы загружаются, затем select() отбрасывает ненужные")
    print("  → Для column pruning используйте Parquet или Feather")
    print()


def inspect_nested_ipc():
    """Шаг 6: Чтение IPC с вложенными типами (List, Struct)."""
    path = os.path.join(DATA_DIR, "nested_types.arrow")

    print("=" * 60)
    print("NESTED TYPES IN IPC")
    print("=" * 60)

    reader = ipc.open_file(path)
    table = reader.read_all()

    print(f"  Schema:")
    for field in table.schema:
        print(f"    {field.name}: {field.type}")
    print()

    # Первые 3 строки
    print("  Sample rows:")
    for i in range(3):
        row = {col: table.column(col)[i].as_py() for col in table.column_names}
        print(f"    [{i}] user_id={row['user_id']}, "
              f"tags={row['tags']}, "
              f"city={row['address']['city']}")
    print()

    # Буферная структура List столбца
    tags_col = table.column("tags")
    chunk = tags_col.chunk(0)
    print(f"  List column 'tags':")
    print(f"    Num buffers: {chunk.nbuffers}")
    print(f"    Offsets type: {chunk.offsets.type}")
    print(f"    Values (flat): {chunk.values[:10].to_pylist()}")
    print()


if __name__ == "__main__":
    read_ipc_file()
    read_ipc_stream()
    compare_file_vs_stream()
    memory_mapped_access()
    column_selection()
    inspect_nested_ipc()
    print("✅ IPC операции завершены!")
