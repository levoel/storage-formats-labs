"""
generate_data.py — Создаёт sample Arrow IPC и Feather файлы
для исследования в упражнениях лаборатории.

Файлы:
  data/simple_int32.arrow       — простой int32 массив → IPC file
  data/mixed_types.arrow        — таблица с int64/string/float64/bool/nullable → IPC file
  data/mixed_types_stream.arrows — те же данные → IPC stream format
  data/nested_types.arrow       — вложенные List и Struct столбцы → IPC file
  data/dict_encoded.arrow       — dictionary-encoded строки → IPC file
  data/sample_table.feather     — Feather v2 (IPC file) для быстрого I/O
"""

import pyarrow as pa
import pyarrow.ipc as ipc
import pyarrow.feather as feather
import random
import os

random.seed(42)

DATA_DIR = "/app/data"
os.makedirs(DATA_DIR, exist_ok=True)

# ── 1) Простой int32 массив → IPC file ──────────────────────────
values = list(range(0, 1000))
simple_array = pa.array(values, type=pa.int32())
simple_table = pa.table({"value": simple_array})

path_simple = os.path.join(DATA_DIR, "simple_int32.arrow")
with ipc.new_file(path_simple, simple_table.schema) as writer:
    writer.write_table(simple_table)
print(f"✓ simple_int32.arrow — 1000 int32 values, IPC file format")

# ── 2) Смешанные типы → IPC file + IPC stream ───────────────────
num_rows = 10_000

ids = list(range(num_rows))
names = [f"user_{i:05d}" for i in range(num_rows)]
scores = [round(random.uniform(0.0, 100.0), 2) for _ in range(num_rows)]
active = [random.choice([True, False]) for _ in range(num_rows)]
# Nullable: каждое 7-е значение — null
ages = [random.randint(18, 80) if i % 7 != 0 else None for i in range(num_rows)]

mixed_table = pa.table({
    "id": pa.array(ids, type=pa.int64()),
    "name": pa.array(names, type=pa.string()),
    "score": pa.array(scores, type=pa.float64()),
    "active": pa.array(active, type=pa.bool_()),
    "age": pa.array(ages, type=pa.int32()),  # nullable
})

# IPC file format
path_mixed = os.path.join(DATA_DIR, "mixed_types.arrow")
with ipc.new_file(path_mixed, mixed_table.schema) as writer:
    # Записываем в 2 batch по 5000 строк
    writer.write_table(mixed_table.slice(0, 5000))
    writer.write_table(mixed_table.slice(5000))
print(f"✓ mixed_types.arrow — {num_rows} rows, 5 columns, 2 batches, IPC file")

# IPC stream format
path_stream = os.path.join(DATA_DIR, "mixed_types_stream.arrows")
with ipc.new_stream(path_stream, mixed_table.schema) as writer:
    writer.write_table(mixed_table.slice(0, 5000))
    writer.write_table(mixed_table.slice(5000))
print(f"✓ mixed_types_stream.arrows — same data, IPC stream format")

# ── 3) Вложенные типы: List + Struct ────────────────────────────
tag_type = pa.list_(pa.string())
address_type = pa.struct([
    pa.field("city", pa.string()),
    pa.field("zip", pa.string()),
])

n_nested = 5000
user_ids = list(range(n_nested))
tags = []
addresses = []
for i in range(n_nested):
    num_tags = random.randint(0, 5)
    tags.append([f"tag_{random.randint(1, 20)}" for _ in range(num_tags)])
    cities = ["Moscow", "Berlin", "Tokyo", "New York", "London"]
    addresses.append({
        "city": random.choice(cities),
        "zip": f"{random.randint(10000, 99999)}",
    })

nested_table = pa.table({
    "user_id": pa.array(user_ids, type=pa.int32()),
    "tags": pa.array(tags, type=tag_type),
    "address": pa.array(addresses, type=address_type),
})

path_nested = os.path.join(DATA_DIR, "nested_types.arrow")
with ipc.new_file(path_nested, nested_table.schema) as writer:
    writer.write_table(nested_table)
print(f"✓ nested_types.arrow — {n_nested} rows, List + Struct columns")

# ── 4) Dictionary-encoded строки ────────────────────────────────
categories = ["electronics", "clothing", "food", "books", "sports",
              "home", "toys", "beauty", "automotive", "garden"]
n_dict = 10_000
cat_values = [random.choice(categories) for _ in range(n_dict)]
amounts = [round(random.uniform(5.0, 500.0), 2) for _ in range(n_dict)]

dict_table = pa.table({
    "category": pa.array(cat_values).dictionary_encode(),
    "amount": pa.array(amounts, type=pa.float64()),
})

path_dict = os.path.join(DATA_DIR, "dict_encoded.arrow")
with ipc.new_file(path_dict, dict_table.schema) as writer:
    writer.write_table(dict_table)
print(f"✓ dict_encoded.arrow — {n_dict} rows, dictionary-encoded category")

# ── 5) Feather v2 файл ─────────────────────────────────────────
feather.write_feather(mixed_table, os.path.join(DATA_DIR, "sample_table.feather"))
print(f"✓ sample_table.feather — Feather v2, {num_rows} rows")

print(f"\n✅ All sample Arrow/Feather files generated in {DATA_DIR}/")
