"""
Упражнение 2: Анализ stripes
==============================

Цель: Исследовать stripe-level данные — per-stripe row counts,
column projection, сравнение отсортированных и неотсортированных данных.

Запуск: python exercises/02_stripe_analysis.py
"""

import pyarrow.orc as orc
import time

DATA_PATH = "/app/data/orders.orc"
SORTED_PATH = "/app/data/sorted_orders.orc"


def stripe_row_distribution():
    """Шаг 1: Распределение строк по stripes."""
    orc_file = orc.ORCFile(DATA_PATH)

    print("=" * 60)
    print("STRIPE ROW DISTRIBUTION")
    print("=" * 60)
    total_rows = 0
    for i in range(orc_file.nstripes):
        stripe = orc_file.read_stripe(i)
        rows = stripe.num_rows
        total_rows += rows
        bar = "█" * (rows // 1000)
        print(f"  Stripe {i}: {rows:>7,} rows  {bar}")

    print(f"\n  Total: {total_rows:,} rows (expected: {orc_file.nrows:,})")
    print()


def column_projection():
    """Шаг 2: Чтение с column projection — меньше данных."""
    orc_file = orc.ORCFile(DATA_PATH)

    print("=" * 60)
    print("COLUMN PROJECTION COMPARISON")
    print("=" * 60)

    # Чтение всех колонок
    t0 = time.perf_counter()
    full_table = orc_file.read()
    t_full = time.perf_counter() - t0
    full_bytes = full_table.nbytes

    # Чтение 2 колонок
    t0 = time.perf_counter()
    projected = orc_file.read(columns=["amount", "status"])
    t_proj = time.perf_counter() - t0
    proj_bytes = projected.nbytes

    print(f"  Full table:    {full_table.num_columns} cols | {full_bytes:>12,} bytes | {t_full:.4f}s")
    print(f"  Projected:     {projected.num_columns} cols | {proj_bytes:>12,} bytes | {t_proj:.4f}s")
    print(f"  Size reduction: {(1 - proj_bytes / full_bytes) * 100:.1f}%")
    print(f"  Time reduction: {(1 - t_proj / t_full) * 100:.1f}%")
    print()


def per_stripe_statistics():
    """Шаг 3: Вычисляем statistics per stripe — min/max amount."""
    orc_file = orc.ORCFile(DATA_PATH)
    sorted_file = orc.ORCFile(SORTED_PATH)

    print("=" * 60)
    print("PER-STRIPE STATISTICS: amount column")
    print("=" * 60)

    print("\n  --- Unsorted (orders.orc) ---")
    for i in range(orc_file.nstripes):
        stripe = orc_file.read_stripe(i, columns=["amount"])
        amounts = stripe.column("amount").to_pylist()
        min_val = min(amounts)
        max_val = max(amounts)
        print(f"  Stripe {i}: min={min_val:>8.2f}  max={max_val:>8.2f}  range={max_val - min_val:>8.2f}")

    print("\n  --- Sorted (sorted_orders.orc) ---")
    for i in range(sorted_file.nstripes):
        stripe = sorted_file.read_stripe(i, columns=["amount"])
        amounts = stripe.column("amount").to_pylist()
        min_val = min(amounts)
        max_val = max(amounts)
        print(f"  Stripe {i}: min={min_val:>8.2f}  max={max_val:>8.2f}  range={max_val - min_val:>8.2f}")

    print()
    print("  → Задание: Почему range у sorted файла меньше?")
    print("  → Задание: Как это влияет на predicate pushdown?")
    print("  → Задание: WHERE amount BETWEEN 1000 AND 2000 — сколько stripes")
    print("    пропустит reader для sorted vs unsorted?")
    print()


def stripe_level_read():
    """Шаг 4: Чтение отдельных stripes с projection."""
    orc_file = orc.ORCFile(DATA_PATH)

    print("=" * 60)
    print("STRIPE-LEVEL READ")
    print("=" * 60)

    # Чтение одного stripe, 2 колонки
    stripe = orc_file.read_stripe(0, columns=["order_id", "amount"])
    print(f"  Stripe 0 (2 columns):")
    print(f"    Rows:    {stripe.num_rows:,}")
    print(f"    Columns: {stripe.schema.names}")
    print(f"    Bytes:   {stripe.nbytes:,}")
    print()

    # Показываем первые 5 строк
    print("  First 5 rows:")
    for i in range(min(5, stripe.num_rows)):
        row = {name: stripe.column(name)[i].as_py() for name in stripe.schema.names}
        print(f"    {row}")
    print()

    print("  → Задание: Прочитайте stripe 2 с колонками city, temperature.")
    print("  → Задание: Вычислите среднюю температуру per stripe.")


if __name__ == "__main__":
    stripe_row_distribution()
    column_projection()
    per_stripe_statistics()
    stripe_level_read()
