"""
generate_data.py — Создаёт sample Parquet-файлы с разными настройками
для исследования в упражнениях лаборатории.

Файлы:
  data/orders.parquet          — 100K строк, 4 row groups, Snappy, dictionary encoding
  data/orders_zstd.parquet     — те же данные, Zstd compression
  data/orders_plain.parquet    — те же данные, без dictionary (PLAIN encoding)
  data/orders_small_rg.parquet — те же данные, маленькие row groups (8 KB)
  data/nested_events.parquet   — вложенная структура с arrays для Dremel-инспекции
  data/sorted_orders.parquet   — данные отсортированы по amount для демонстрации statistics
"""

import pyarrow as pa
import pyarrow.parquet as pq
import random
import os

random.seed(42)

DATA_DIR = "/app/data"
os.makedirs(DATA_DIR, exist_ok=True)

NUM_ROWS = 100_000
ROW_GROUP_SIZE = NUM_ROWS // 4  # 4 row groups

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
# Timestamps с шагом ~1 секунда (хорошо для delta encoding)
base_ts = 1700000000
timestamps = [base_ts + i for i in range(NUM_ROWS)]
# Float температуры (хорошо для BYTE_STREAM_SPLIT)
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

# 1) Стандартный: Snappy + dictionary
pq.write_table(
    table,
    os.path.join(DATA_DIR, "orders.parquet"),
    compression="snappy",
    use_dictionary=True,
    row_group_size=ROW_GROUP_SIZE,
)
print(f"✓ orders.parquet — {NUM_ROWS} rows, 4 RG, Snappy, dictionary")

# 2) Zstd compression
pq.write_table(
    table,
    os.path.join(DATA_DIR, "orders_zstd.parquet"),
    compression="zstd",
    use_dictionary=True,
    row_group_size=ROW_GROUP_SIZE,
)
print(f"✓ orders_zstd.parquet — Zstd compression")

# 3) Без dictionary (PLAIN encoding)
pq.write_table(
    table,
    os.path.join(DATA_DIR, "orders_plain.parquet"),
    compression="snappy",
    use_dictionary=False,
    row_group_size=ROW_GROUP_SIZE,
)
print(f"✓ orders_plain.parquet — PLAIN encoding, no dictionary")

# 4) Маленькие row groups (8 KB)
pq.write_table(
    table,
    os.path.join(DATA_DIR, "orders_small_rg.parquet"),
    compression="snappy",
    use_dictionary=True,
    row_group_size=500,  # ~500 строк per RG → много маленьких RG
)
print(f"✓ orders_small_rg.parquet — small row groups (~500 rows)")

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

pq.write_table(
    sorted_table,
    os.path.join(DATA_DIR, "sorted_orders.parquet"),
    compression="snappy",
    use_dictionary=True,
    row_group_size=ROW_GROUP_SIZE,
)
print(f"✓ sorted_orders.parquet — sorted by amount, 4 RG")

# 6) Вложенные данные для Dremel-инспекции
events = []
for i in range(1000):
    if i % 10 == 0:
        # Каждая 10-я запись — payload is null
        events.append({"event_id": f"EVT-{i:04d}", "payload": None})
    elif i % 5 == 0:
        # Каждая 5-я — payload с пустым массивом items
        events.append({"event_id": f"EVT-{i:04d}", "payload": {"source": "api", "items": []}})
    else:
        num_items = random.randint(1, 4)
        items = []
        for j in range(num_items):
            item = {"name": f"item-{j}", "qty": random.randint(1, 10) if random.random() > 0.2 else None}
            items.append(item)
        events.append({
            "event_id": f"EVT-{i:04d}",
            "payload": {"source": random.choice(["api", "web", "mobile"]), "items": items},
        })

# Создаём Arrow таблицу с nested schema
item_type = pa.struct([
    pa.field("name", pa.string()),
    pa.field("qty", pa.int32()),
])
payload_type = pa.struct([
    pa.field("source", pa.string()),
    pa.field("items", pa.list_(item_type)),
])

event_ids = [e["event_id"] for e in events]
payloads = []
for e in events:
    if e["payload"] is None:
        payloads.append(None)
    else:
        items = []
        for item in e["payload"]["items"]:
            items.append({"name": item["name"], "qty": item["qty"]})
        payloads.append({"source": e["payload"]["source"], "items": items})

nested_table = pa.table({
    "event_id": pa.array(event_ids, type=pa.string()),
    "payload": pa.array(payloads, type=payload_type),
})

pq.write_table(
    nested_table,
    os.path.join(DATA_DIR, "nested_events.parquet"),
    compression="snappy",
    row_group_size=500,
)
print(f"✓ nested_events.parquet — 1000 events, nested schema with arrays")

print(f"\n✅ All sample Parquet files generated in {DATA_DIR}/")
