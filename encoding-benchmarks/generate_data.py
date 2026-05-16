"""
generate_data.py — Создаёт sample-данные для упражнений по сравнению кодировок.

Файлы:
  data/encoding_data.parquet  — 500K строк с колонками, оптимальными для разных кодировок
  data/encoding_data.csv      — CSV-версия для импорта в DuckDB

Типы данных:
  - low_cardinality_str   : 6 уникальных строк (dictionary)
  - high_cardinality_str  : 400K уникальных URL (FSST/plain)
  - monotonic_ts          : timestamps с шагом ~1 сек (delta)
  - financial_price       : float64, 2 десятичных знака (BYTE_STREAM_SPLIT / ALP)
  - sensor_temperature    : float64, IoT-датчик ±0.3°C (BYTE_STREAM_SPLIT)
  - boolean_flag          : 90% TRUE (RLE)
  - sorted_boolean_flag   : отсортированная версия boolean_flag
  - small_int_counter     : int32, значения 0–100 (FOR + BitPacking)
  - nullable_category     : 30% NULL (definition levels / PRESENT stream)
"""

import pyarrow as pa
import pyarrow.parquet as pq
import random
import os
import csv

random.seed(42)

DATA_DIR = "/app/data"
os.makedirs(DATA_DIR, exist_ok=True)

NUM_ROWS = 500_000

# --- Генерация данных ---

# Low cardinality строки → dictionary encoding
statuses = ["active", "pending", "completed", "cancelled", "refunded", "processing"]
low_card = [random.choice(statuses) for _ in range(NUM_ROWS)]

# High cardinality строки → FSST / PLAIN
domains = ["api.example.com", "cdn.storage.io", "logs.internal.net", "metrics.prod.cloud", "auth.service.dev"]
high_card = [f"https://{random.choice(domains)}/v2/resource/{i:06d}?ts={random.randint(1000, 9999)}" for i in range(NUM_ROWS)]

# Monotonic timestamps → delta encoding
base_ts = 1700000000
monotonic_ts = [base_ts + i + random.randint(0, 2) for i in range(NUM_ROWS)]

# Financial prices → BYTE_STREAM_SPLIT / ALP
financial_price = [round(random.uniform(0.99, 9999.99), 2) for _ in range(NUM_ROWS)]

# IoT sensor temperature → BYTE_STREAM_SPLIT
sensor_temp = [22.5 + random.gauss(0, 0.3) for _ in range(NUM_ROWS)]

# Boolean flag → RLE
bool_flag = [random.random() > 0.1 for _ in range(NUM_ROWS)]

# Sorted boolean flag → RLE (эффективнее)
sorted_bool_flag = sorted(bool_flag)

# Small integer counter → FOR + BitPacking
small_int = [random.randint(0, 100) for _ in range(NUM_ROWS)]

# Nullable category → definition levels / PRESENT stream
categories = ["electronics", "clothing", "food", "books", "sports"]
nullable_cat = [random.choice(categories) if random.random() > 0.3 else None for _ in range(NUM_ROWS)]

# --- Запись Parquet ---
table = pa.table({
    "low_cardinality_str": pa.array(low_card, type=pa.string()),
    "high_cardinality_str": pa.array(high_card, type=pa.string()),
    "monotonic_ts": pa.array(monotonic_ts, type=pa.int64()),
    "financial_price": pa.array(financial_price, type=pa.float64()),
    "sensor_temperature": pa.array(sensor_temp, type=pa.float64()),
    "boolean_flag": pa.array(bool_flag, type=pa.bool_()),
    "sorted_boolean_flag": pa.array(sorted_bool_flag, type=pa.bool_()),
    "small_int_counter": pa.array(small_int, type=pa.int32()),
    "nullable_category": pa.array(nullable_cat, type=pa.string()),
})

pq.write_table(
    table,
    os.path.join(DATA_DIR, "encoding_data.parquet"),
    compression="snappy",
    use_dictionary=True,
    row_group_size=125_000,
)
print(f"✓ encoding_data.parquet — {NUM_ROWS:,} rows, 4 row groups, 9 columns")

# --- Запись CSV для DuckDB импорта ---
csv_path = os.path.join(DATA_DIR, "encoding_data.csv")
with open(csv_path, "w", newline="") as f:
    writer = csv.writer(f)
    writer.writerow([
        "low_cardinality_str", "high_cardinality_str", "monotonic_ts",
        "financial_price", "sensor_temperature", "boolean_flag",
        "sorted_boolean_flag", "small_int_counter", "nullable_category",
    ])
    for i in range(NUM_ROWS):
        writer.writerow([
            low_card[i], high_card[i], monotonic_ts[i],
            financial_price[i], sensor_temp[i], bool_flag[i],
            sorted_bool_flag[i], small_int[i],
            nullable_cat[i] if nullable_cat[i] is not None else "",
        ])
print(f"✓ encoding_data.csv — {NUM_ROWS:,} rows for DuckDB import")

print(f"\n✅ All sample data generated in {DATA_DIR}/")
