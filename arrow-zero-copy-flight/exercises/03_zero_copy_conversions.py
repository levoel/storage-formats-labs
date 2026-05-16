"""
Упражнение 3: Zero-copy конверсии между Arrow, pandas и NumPy
==============================================================

Цель: Показать какие конверсии между Arrow, pandas и NumPy
являются zero-copy (разделяют память), а какие — копируют данные.
Используем pyarrow.total_allocated_bytes() как доказательство.

Запуск: python exercises/03_zero_copy_conversions.py
"""

import pyarrow as pa
import numpy as np
import pandas as pd
import ctypes


def get_array_data_address(np_arr):
    """Получить адрес первого элемента numpy массива."""
    return np_arr.ctypes.data


def arrow_to_numpy_zero_copy():
    """Шаг 1: Arrow → NumPy — zero-copy для примитивных типов без null."""
    arr = pa.array([1.0, 2.0, 3.0, 4.0, 5.0], type=pa.float64())

    print("=" * 60)
    print("ARROW → NUMPY (zero-copy)")
    print("=" * 60)

    # zero_copy_only=True — упадёт, если zero-copy невозможен
    np_arr = arr.to_numpy(zero_copy_only=True)

    arrow_buf = arr.buffers()[1]
    numpy_addr = get_array_data_address(np_arr)

    print(f"  Arrow buffer address: 0x{arrow_buf.address:x}")
    print(f"  NumPy data address:   0x{numpy_addr:x}")
    print(f"  Same memory?          {arrow_buf.address == numpy_addr}")
    print(f"  NumPy values: {np_arr}")
    print()

    # С null — zero-copy невозможен (NumPy не имеет null bitmap)
    arr_null = pa.array([1.0, None, 3.0], type=pa.float64())
    print("  Arrow с nulls → NumPy:")
    try:
        arr_null.to_numpy(zero_copy_only=True)
        print("    ✓ Zero-copy успешен (неожиданно!)")
    except pa.lib.ArrowInvalid as e:
        print(f"    ✗ Zero-copy невозможен: {e}")
        np_copy = arr_null.to_numpy(zero_copy_only=False)
        print(f"    → С копированием: {np_copy} (NaN заменяет null)")
    print()


def numpy_to_arrow_zero_copy():
    """Шаг 2: NumPy → Arrow — zero-copy для C-contiguous массивов."""
    np_arr = np.array([10, 20, 30, 40, 50], dtype=np.int64)

    print("=" * 60)
    print("NUMPY → ARROW (zero-copy)")
    print("=" * 60)

    allocated_before = pa.total_allocated_bytes()
    arrow_arr = pa.array(np_arr)
    allocated_after = pa.total_allocated_bytes()

    print(f"  PyArrow allocated bytes before: {allocated_before}")
    print(f"  PyArrow allocated bytes after:  {allocated_after}")
    print(f"  New allocation: {allocated_after - allocated_before} bytes")
    print(f"  → Если 0 — Arrow ссылается на буфер NumPy, zero-copy")
    print()

    numpy_addr = get_array_data_address(np_arr)
    arrow_buf = arrow_arr.buffers()[1]
    print(f"  NumPy data address: 0x{numpy_addr:x}")
    print(f"  Arrow buffer addr:  0x{arrow_buf.address:x}")
    same = numpy_addr == arrow_buf.address
    print(f"  Same memory? {same}")
    if same:
        print("  ✓ Zero-copy: Arrow обёртывает NumPy буфер")
    else:
        print("  → Копия создана (зависит от версии PyArrow и выравнивания)")
    print()


def arrow_to_pandas_analysis():
    """Шаг 3: Arrow → pandas — когда zero-copy, а когда нет."""
    print("=" * 60)
    print("ARROW → PANDAS — ZERO-COPY ANALYSIS")
    print("=" * 60)

    # Случай 1: int64 без null — zero-copy
    int_arr = pa.array(list(range(10000)), type=pa.int64())
    allocated_before = pa.total_allocated_bytes()
    int_series = int_arr.to_pandas()
    alloc_int = pa.total_allocated_bytes() - allocated_before
    print(f"  int64 (no nulls):  alloc={alloc_int:>6} bytes → {'zero-copy' if alloc_int == 0 else 'copied'}")

    # Случай 2: float64 без null — zero-copy
    float_arr = pa.array([1.1, 2.2, 3.3] * 3333, type=pa.float64())
    allocated_before = pa.total_allocated_bytes()
    float_series = float_arr.to_pandas()
    alloc_float = pa.total_allocated_bytes() - allocated_before
    print(f"  float64 (no nulls): alloc={alloc_float:>6} bytes → {'zero-copy' if alloc_float == 0 else 'copied'}")

    # Случай 3: string — всегда копия (pandas использует Python objects или ArrowDtype)
    str_arr = pa.array(["hello"] * 10000, type=pa.string())
    allocated_before = pa.total_allocated_bytes()
    str_series = str_arr.to_pandas()
    alloc_str = pa.total_allocated_bytes() - allocated_before
    print(f"  string:            alloc={alloc_str:>6} bytes → {'zero-copy' if alloc_str == 0 else 'copied'}")

    # Случай 4: int64 с nulls — копия (pandas не знает bitmap)
    null_arr = pa.array([1, None, 3, None, 5] * 2000, type=pa.int64())
    allocated_before = pa.total_allocated_bytes()
    null_series = null_arr.to_pandas()
    alloc_null = pa.total_allocated_bytes() - allocated_before
    print(f"  int64 (with nulls): alloc={alloc_null:>6} bytes → {'zero-copy' if alloc_null == 0 else 'copied'}")

    print()
    print("  Правила zero-copy Arrow → pandas:")
    print("    ✓ Примитивные типы (int, float, bool) без null → zero-copy")
    print("    ✗ Строки → всегда копия (другой формат хранения)")
    print("    ✗ Массивы с null → копия (pandas не имеет validity bitmap)")
    print("    ✗ Nested типы → копия (pandas не поддерживает нативно)")
    print()


def pandas_arrow_backend():
    """Шаг 4: pandas с ArrowDtype — нативная поддержка Arrow буферов."""
    print("=" * 60)
    print("PANDAS WITH ARROW BACKEND")
    print("=" * 60)

    # Создаём таблицу
    table = pa.table({
        "id": pa.array(list(range(10000)), type=pa.int64()),
        "name": pa.array([f"user_{i}" for i in range(10000)], type=pa.string()),
        "score": pa.array([i * 0.1 for i in range(10000)], type=pa.float64()),
        "active": pa.array([i % 3 != 0 for i in range(10000)], type=pa.bool_()),
    })

    # Обычная конверсия
    allocated_before = pa.total_allocated_bytes()
    df_regular = table.to_pandas()
    alloc_regular = pa.total_allocated_bytes() - allocated_before

    # С types_mapper для ArrowDtype
    allocated_before = pa.total_allocated_bytes()
    df_arrow = table.to_pandas(types_mapper=pd.ArrowDtype)
    alloc_arrow = pa.total_allocated_bytes() - allocated_before

    print(f"  Regular to_pandas() allocation: {alloc_regular:>10,} bytes")
    print(f"  ArrowDtype to_pandas() alloc:   {alloc_arrow:>10,} bytes")
    print()
    print(f"  Regular dtypes:   {dict(df_regular.dtypes)}")
    print(f"  ArrowDtype dtypes: {dict(df_arrow.dtypes)}")
    print()
    print("  → ArrowDtype хранит данные в Arrow буферах внутри pandas")
    print("  → Нативная поддержка null (без NaN хаков)")
    print("  → Нативная поддержка строк (без Python objects)")
    print()


def prove_zero_copy_with_allocation():
    """Шаг 5: Итоговое доказательство через total_allocated_bytes()."""
    print("=" * 60)
    print("PROOF: total_allocated_bytes()")
    print("=" * 60)

    base = pa.total_allocated_bytes()
    print(f"  Baseline allocation: {base:,} bytes")

    # Создаём большую таблицу
    big_arr = pa.array(list(range(100_000)), type=pa.int64())
    after_create = pa.total_allocated_bytes()
    print(f"  After creating 100K int64: +{after_create - base:,} bytes")

    # Zero-copy slice — не аллоцирует
    sliced = big_arr.slice(50000, 25000)
    after_slice = pa.total_allocated_bytes()
    print(f"  After zero-copy slice: +{after_slice - after_create:,} bytes (should be 0)")

    # Конвертируем в numpy (zero-copy)
    np_arr = big_arr.to_numpy(zero_copy_only=True)
    after_numpy = pa.total_allocated_bytes()
    print(f"  After to_numpy(zero_copy_only=True): +{after_numpy - after_slice:,} bytes (should be 0)")

    # Конвертируем в pandas
    series = big_arr.to_pandas()
    after_pandas = pa.total_allocated_bytes()
    print(f"  After to_pandas(): +{after_pandas - after_numpy:,} bytes")

    print()
    print(f"  Final total allocation: {pa.total_allocated_bytes():,} bytes")
    print()


if __name__ == "__main__":
    arrow_to_numpy_zero_copy()
    numpy_to_arrow_zero_copy()
    arrow_to_pandas_analysis()
    pandas_arrow_backend()
    prove_zero_copy_with_allocation()
    print("✅ Zero-copy анализ завершён!")
