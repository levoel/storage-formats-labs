"""
generate_data.py — Создаёт sample ORC-файлы с разными настройками
для исследования в упражнениях лаборатории.

Файлы:
  data/orders.orc             — 100K строк, Snappy compression, dictionary encoding
  data/orders_zlib.orc        — те же данные, Zlib compression
  data/orders_none.orc        — те же данные, без компрессии
  data/orders_zstd.orc        — те же данные, Zstd compression
  data/sorted_orders.orc      — данные отсортированы по amount
  data/nested_events.orc      — вложенная структура (struct + map)
"""

import pyarrow as pa
import pyarrow.orc as orc
import random
import os

random.seed(42)

DATA_DIR = "/app/data"
os.makedirs(DATA_DIR, exist_ok=True)

NUM_ROWS = 100_000

# --- Генерация базовых данных ---
statuses = ["active", "pending", "completed", "cancelled", "refunded", "shipped", "returned", "processing"]
regions = ["EU", "US", "APAC", "LATAM"]
cities = ["Moscow", "Berlin", "Tokyo", "New York", "São Paulo", "London", "Paris", "Sydney", "Mumbai", "Toronto"]

order_ids = [f"ORD-{i:06d}" for i in range(NUM_ROWS)]
amounts = [round(random.uniform(10.0, 5000.0), 2) for _ in range(NUM_ROWS)]
status_col = [random.choice(statuses) for _ in range(NUM_ROWS)]
region_col = [random.choice(regions) for _ in range(NUM_ROWS)]
city_col = [random.choice(cities) for _ in range(NUM_ROWS)]
quantities = [random.randint(1, 100) for _ in range(NUM_ROWS)]
# Timestamps с шагом ~1 секунда (хорошо для delta/RLEv2 encoding)
base_ts = 1700000000
timestamps = [base_ts + i for i in range(NUM_ROWS)]
# Float температуры (коррелированные значения)
temperatures = [20.0 + random.gauss(0, 0.5) for _ in range(NUM_ROWS)]

table = pa.table({
    "order_id": pa.array(order_ids, type=pa.string()),
    "amount": pa.array(amounts, type=pa.float64()),
    "status": pa.array(status_col, type=pa.string()),
    "region": pa.array(region_col, type=pa.string()),
    "city": pa.array(city_col, type=pa.string()),
    "quantity": pa.array(quantities, type=pa.int32()),
    "created_at": pa.array(timestamps, type=pa.int64()),
    "temperature": pa.array(temperatures, type=pa.float64()),
})

# 1) Snappy compression (ORC default)
orc.write_table(
    table,
    os.path.join(DATA_DIR, "orders.orc"),
    compression="snappy",
)
print(f"✓ orders.orc — {NUM_ROWS} rows, Snappy compression")

# 2) Zlib compression
orc.write_table(
    table,
    os.path.join(DATA_DIR, "orders_zlib.orc"),
    compression="zlib",
)
print(f"✓ orders_zlib.orc — Zlib compression")

# 3) No compression
orc.write_table(
    table,
    os.path.join(DATA_DIR, "orders_none.orc"),
    compression="uncompressed",
)
print(f"✓ orders_none.orc — no compression")

# 4) Zstd compression
orc.write_table(
    table,
    os.path.join(DATA_DIR, "orders_zstd.orc"),
    compression="zstd",
)
print(f"✓ orders_zstd.orc — Zstd compression")

# 5) Отсортированные данные (по amount) для statistics demo
sorted_indices = sorted(range(NUM_ROWS), key=lambda i: amounts[i])
sorted_table = pa.table({
    "order_id": pa.array([order_ids[i] for i in sorted_indices], type=pa.string()),
    "amount": pa.array([amounts[i] for i in sorted_indices], type=pa.float64()),
    "status": pa.array([status_col[i] for i in sorted_indices], type=pa.string()),
    "region": pa.array([region_col[i] for i in sorted_indices], type=pa.string()),
    "city": pa.array([city_col[i] for i in sorted_indices], type=pa.string()),
    "quantity": pa.array([quantities[i] for i in sorted_indices], type=pa.int32()),
    "created_at": pa.array([timestamps[i] for i in sorted_indices], type=pa.int64()),
    "temperature": pa.array([temperatures[i] for i in sorted_indices], type=pa.float64()),
})

orc.write_table(
    sorted_table,
    os.path.join(DATA_DIR, "sorted_orders.orc"),
    compression="snappy",
)
print(f"✓ sorted_orders.orc — sorted by amount, Snappy")

# 6) Вложенные данные — struct + map
# ORC через pyarrow поддерживает struct, list, map
events = []
for i in range(1000):
    if i % 10 == 0:
        events.append({
            "event_id": f"EVT-{i:04d}",
            "source": None,
            "tags": None,
        })
    else:
        num_tags = random.randint(1, 5)
        tag_keys = [f"tag_{j}" for j in range(num_tags)]
        tag_values = [f"val_{random.randint(0, 100)}" for _ in range(num_tags)]
        events.append({
            "event_id": f"EVT-{i:04d}",
            "source": random.choice(["api", "web", "mobile", "batch"]),
            "tags": dict(zip(tag_keys, tag_values)),
        })

event_ids = [e["event_id"] for e in events]
sources = [e["source"] for e in events]
tags = [e["tags"] for e in events]

# Construct Arrow arrays for map type
map_type = pa.map_(pa.string(), pa.string())
nested_table = pa.table({
    "event_id": pa.array(event_ids, type=pa.string()),
    "source": pa.array(sources, type=pa.string()),
    "tags": pa.array(tags, type=map_type),
})

orc.write_table(
    nested_table,
    os.path.join(DATA_DIR, "nested_events.orc"),
    compression="snappy",
)
print(f"✓ nested_events.orc — 1000 events, struct + map types")

print(f"\n✅ All sample ORC files generated in {DATA_DIR}/")
