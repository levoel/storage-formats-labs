"""
Упражнение 3: Statistics и Predicate Pushdown
===============================================

Цель: Продемонстрировать, как min/max statistics и сортировка данных
влияют на количество прочитанных row groups при фильтрации.

Запуск: python exercises/03_statistics_pushdown.py
"""

import pyarrow.parquet as pq
import time

UNSORTED_PATH = "/app/data/orders.parquet"
SORTED_PATH = "/app/data/sorted_orders.parquet"


def show_statistics(path, column_name, label):
    """Показываем min/max statistics для колонки в каждом row group."""
    metadata = pq.read_metadata(path)

    print(f"\n{'=' * 70}")
    print(f"STATISTICS: {label} — column '{column_name}'")
    print(f"{'=' * 70}")

    col_index = None
    pf = pq.ParquetFile(path)
    for i, field in enumerate(pf.schema_arrow):
        if field.name == column_name:
            col_index = i
            break

    if col_index is None:
        print(f"  Column '{column_name}' not found!")
        return

    for i in range(metadata.num_row_groups):
        rg = metadata.row_group(i)
        col = rg.column(col_index)
        if col.is_stats_set and col.statistics.has_min_max:
            stats = col.statistics
            print(f"  RG {i}: min={stats.min:>10}, max={stats.max:>10}, "
                  f"null_count={stats.null_count}, num_values={stats.num_values:,}")
        else:
            print(f"  RG {i}: statistics not available")


def simulate_pushdown(path, column_name, predicate_value, label):
    """Симулируем predicate pushdown — какие RG можно пропустить."""
    metadata = pq.read_metadata(path)

    print(f"\n{'=' * 70}")
    print(f"PREDICATE PUSHDOWN: {label}")
    print(f"  Filter: WHERE {column_name} > {predicate_value}")
    print(f"{'=' * 70}")

    col_index = None
    pf = pq.ParquetFile(path)
    for i, field in enumerate(pf.schema_arrow):
        if field.name == column_name:
            col_index = i
            break

    skipped = 0
    read = 0
    for i in range(metadata.num_row_groups):
        rg = metadata.row_group(i)
        col = rg.column(col_index)
        if col.is_stats_set and col.statistics.has_min_max:
            stats = col.statistics
            # Predicate: column > value
            # Можно пропустить RG, если max <= value (все значения ≤ predicate)
            if stats.max <= predicate_value:
                print(f"  RG {i}: SKIP (max={stats.max} ≤ {predicate_value})")
                skipped += 1
            else:
                print(f"  RG {i}: READ (max={stats.max} > {predicate_value}, min={stats.min})")
                read += 1
        else:
            print(f"  RG {i}: READ (no statistics)")
            read += 1

    total = skipped + read
    print(f"\n  Result: {skipped}/{total} row groups skipped ({skipped/total*100:.0f}% pruning)")


def measure_filtered_read(path, column_name, predicate_value, label):
    """Измеряем время чтения с фильтром."""
    import pyarrow.dataset as ds

    print(f"\n  Measuring read time: {label}...")

    # Без фильтра
    start = time.perf_counter()
    table_full = pq.read_table(path, columns=[column_name, "order_id"])
    full_time = time.perf_counter() - start

    # С фильтром (PyArrow row group pruning)
    start = time.perf_counter()
    dataset = ds.dataset(path, format="parquet")
    table_filtered = dataset.to_table(
        columns=[column_name, "order_id"],
        filter=ds.field(column_name) > predicate_value,
    )
    filtered_time = time.perf_counter() - start

    print(f"    Full read:     {table_full.num_rows:>8,} rows in {full_time:.4f}s")
    print(f"    Filtered read: {table_filtered.num_rows:>8,} rows in {filtered_time:.4f}s")
    if filtered_time > 0:
        print(f"    Speedup:       {full_time / filtered_time:.1f}x")


def experiment_sorted_vs_unsorted():
    """Главный эксперимент: сравниваем pushdown на сортированных и несортированных данных."""
    print("\n" + "=" * 70)
    print("EXPERIMENT: Sorted vs Unsorted data — impact on statistics pruning")
    print("=" * 70)

    predicate_value = 4000.0

    # Несортированные данные
    show_statistics(UNSORTED_PATH, "amount", "Unsorted orders")
    simulate_pushdown(UNSORTED_PATH, "amount", predicate_value, "Unsorted orders")
    measure_filtered_read(UNSORTED_PATH, "amount", predicate_value, "Unsorted")

    # Отсортированные данные
    show_statistics(SORTED_PATH, "amount", "Sorted orders")
    simulate_pushdown(SORTED_PATH, "amount", predicate_value, "Sorted orders")
    measure_filtered_read(SORTED_PATH, "amount", predicate_value, "Sorted")

    print("\n" + "-" * 70)
    print("ВЫВОДЫ:")
    print("  → Несортированные данные: min/max перекрываются → 0% pruning")
    print("  → Отсортированные данные: min/max не перекрываются → 75% pruning")
    print("  → Задание: Попробуйте разные predicate_value и наблюдайте за pruning %")
    print("  → Задание: Что произойдёт при predicate_value = 2500 (середина диапазона)?")


if __name__ == "__main__":
    experiment_sorted_vs_unsorted()
    print("\n✅ Упражнение завершено.")
