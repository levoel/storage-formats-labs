"""
Упражнение 1: Инспекция буферов Arrow
======================================

Цель: Научиться исследовать внутреннюю структуру Arrow массивов —
буферы данных, validity bitmap, offsets. Увидеть zero-copy slice.

Запуск: python exercises/01_buffer_inspection.py
"""

import pyarrow as pa


def inspect_primitive_buffers():
    """Шаг 1: Буферы примитивного массива (Int32)."""
    arr = pa.array([10, 20, 30, 40, 50], type=pa.int32())

    print("=" * 60)
    print("PRIMITIVE ARRAY BUFFERS (Int32)")
    print("=" * 60)
    print(f"  Type:       {arr.type}")
    print(f"  Length:     {len(arr)}")
    print(f"  Null count: {arr.null_count}")
    print(f"  Num buffers: {arr.nbuffers}")
    print()

    # Buffer 0: validity bitmap (null bitmap)
    # Buffer 1: data (values)
    for i in range(arr.nbuffers):
        buf = arr.buffers()[i]
        if buf is not None:
            print(f"  Buffer[{i}]: size={buf.size} bytes, address=0x{buf.address:x}")
            # Для data buffer: 5 × 4 bytes (int32) = 20 bytes, но Arrow округляет до 64
            if i == 1:
                print(f"    → Expected: {len(arr)} × 4 = {len(arr) * 4} bytes (data)")
                print(f"    → Actual:   {buf.size} bytes (padded to 64-byte boundary)")
                # Читаем raw bytes
                raw = buf.to_pybytes()[:len(arr) * 4]
                values = [int.from_bytes(raw[j:j+4], 'little') for j in range(0, len(arr) * 4, 4)]
                print(f"    → Values:   {values}")
        else:
            print(f"  Buffer[{i}]: None (no nulls → no validity bitmap)")
    print()


def inspect_nullable_buffers():
    """Шаг 2: Буферы с null значениями — validity bitmap."""
    arr = pa.array([1, None, 3, None, 5], type=pa.int32())

    print("=" * 60)
    print("NULLABLE ARRAY BUFFERS (Int32 with nulls)")
    print("=" * 60)
    print(f"  Values:     {arr.to_pylist()}")
    print(f"  Null count: {arr.null_count}")
    print()

    validity_buf = arr.buffers()[0]
    if validity_buf is not None:
        raw = validity_buf.to_pybytes()
        # Validity bitmap: bit = 1 → valid, bit = 0 → null
        bits = format(raw[0], '08b')[::-1]  # LSB first
        print(f"  Validity bitmap byte: 0b{format(raw[0], '08b')}")
        print(f"  Bit interpretation (LSB first):")
        for i in range(min(5, 8)):
            status = "VALID" if bits[i] == '1' else "NULL"
            print(f"    index {i}: bit={bits[i]} → {status}")

    data_buf = arr.buffers()[1]
    print(f"\n  Data buffer size: {data_buf.size} bytes")
    print(f"  → Slots for nulls still allocated (fixed-width layout)")
    print()


def inspect_string_buffers():
    """Шаг 3: Буферы строкового массива — offsets + data."""
    arr = pa.array(["hello", "world", "!", "arrow"], type=pa.string())

    print("=" * 60)
    print("STRING ARRAY BUFFERS (variable-width)")
    print("=" * 60)
    print(f"  Type:        {arr.type}")
    print(f"  Num buffers: {arr.nbuffers}")
    print()

    # Buffer 0: validity bitmap
    # Buffer 1: offsets (int32, length N+1)
    # Buffer 2: data (concatenated UTF-8 bytes)
    offsets_buf = arr.buffers()[1]
    data_buf = arr.buffers()[2]

    offsets_bytes = offsets_buf.to_pybytes()
    offsets = [
        int.from_bytes(offsets_bytes[i:i+4], 'little')
        for i in range(0, (len(arr) + 1) * 4, 4)
    ]
    print(f"  Offsets: {offsets}")
    print(f"  → String lengths: {[offsets[i+1] - offsets[i] for i in range(len(arr))]}")

    data_bytes = data_buf.to_pybytes()[:offsets[-1]]
    print(f"  Data buffer (raw UTF-8): {data_bytes!r}")
    print(f"  Data buffer (decoded):   '{data_bytes.decode()}'")

    # Показываем каждую строку через offsets
    print()
    for i in range(len(arr)):
        start, end = offsets[i], offsets[i + 1]
        string = data_bytes[start:end].decode()
        print(f"  [{i}] offsets[{start}:{end}] → '{string}'")
    print()


def demonstrate_zero_copy_slice():
    """Шаг 4: Zero-copy slice — срез разделяет буфер с оригиналом."""
    arr = pa.array(list(range(100)), type=pa.int64())

    # Slice НЕ копирует данные — только сдвигает offset
    sliced = arr.slice(10, 20)  # 20 элементов начиная с index 10

    print("=" * 60)
    print("ZERO-COPY SLICE")
    print("=" * 60)

    orig_buf = arr.buffers()[1]
    slice_buf = sliced.buffers()[1]

    print(f"  Original: len={len(arr)}, buffer address=0x{orig_buf.address:x}, size={orig_buf.size}")
    print(f"  Slice:    len={len(sliced)}, buffer address=0x{slice_buf.address:x}, size={slice_buf.size}")
    print()

    same_buffer = orig_buf.address == slice_buf.address
    print(f"  Same buffer address? {same_buffer}")
    print(f"  Slice offset: {sliced.offset}")
    print(f"  → Slice shares memory with original — zero copy!")
    print()

    # Доказательство: изменения в буфере видны обоим
    print(f"  Original[10:12] = {arr.to_pylist()[10:12]}")
    print(f"  Slice[0:2]      = {sliced.to_pylist()[0:2]}")
    print(f"  → Same values — same memory")
    print()


def inspect_dictionary_buffers():
    """Шаг 5: Dictionary-encoded массив — indices + dictionary."""
    arr = pa.array(["cat", "dog", "cat", "bird", "dog", "cat"]).dictionary_encode()

    print("=" * 60)
    print("DICTIONARY-ENCODED ARRAY")
    print("=" * 60)
    print(f"  Type: {arr.type}")
    print(f"  Dictionary: {arr.dictionary.to_pylist()}")
    print(f"  Indices:    {arr.indices.to_pylist()}")
    print()

    # Indices buffer
    idx_bufs = arr.indices.buffers()
    print(f"  Index buffers: {len(idx_bufs)}")
    if idx_bufs[1]:
        print(f"  Index data size: {idx_bufs[1].size} bytes")
        print(f"  Index type: {arr.indices.type} ({arr.indices.type.bit_width} bits)")

    # Dictionary buffer
    dict_bufs = arr.dictionary.buffers()
    print(f"  Dictionary buffers: {len(dict_bufs)}")
    print(f"  → Compact: 6 values stored as {idx_bufs[1].size}-byte indices + "
          f"{sum(b.size for b in dict_bufs if b)} bytes dictionary")
    print()


if __name__ == "__main__":
    inspect_primitive_buffers()
    inspect_nullable_buffers()
    inspect_string_buffers()
    demonstrate_zero_copy_slice()
    inspect_dictionary_buffers()
    print("✅ Буферная инспекция завершена!")
