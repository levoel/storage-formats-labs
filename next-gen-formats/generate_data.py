"""
generate_data.py — Создаёт тестовые данные для упражнений Next-Gen Formats lab.

Результат: data/ содержит:
  data/sensor_readings.parquet — Табличный датасет (10 000 строк сенсорных показаний)
      Поля: sensor_id, timestamp, temperature, humidity, pressure, region, status
  data/sensor_readings.lance/ — Тот же датасет в формате Lance (3 версии)
      v1: Initial insert (10 000 строк)
      v2: Append (2 000 новых строк, регион arctic)
      v3: Delete (удалены строки со status='error')
  data/embeddings.parquet — Векторные эмбеддинги (5 000 строк, 128-dim)
      Поля: item_id, category, vector (128-dim float32), description
  data/embeddings.lance/ — Тот же датасет в формате Lance с ANN-индексом

Данные используются во всех 4 упражнениях.
"""

import os
import random
import time

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

random.seed(42)
np.random.seed(42)

DATA_DIR = "/app/data"
os.makedirs(DATA_DIR, exist_ok=True)

# ═══════════════════════════════════════════════════════════════
# 1. Табличный датасет: показания сенсоров
# ═══════════════════════════════════════════════════════════════

print("=" * 60)
print("Создание табличного датасета: sensor_readings")
print("=" * 60)

N_SENSORS = 10_000
REGIONS = ["eu-west", "eu-east", "us-east", "us-west", "ap-south", "ap-north"]
STATUSES = ["ok", "warning", "error", "maintenance"]

sensor_ids = [f"sensor_{i:05d}" for i in range(N_SENSORS)]
timestamps = [
    int(time.mktime((2024, 1, 1, 0, 0, 0, 0, 0, 0))) + random.randint(0, 180 * 86400)
    for _ in range(N_SENSORS)
]
temperatures = [round(random.gauss(22.0, 8.0), 2) for _ in range(N_SENSORS)]
humidities = [round(random.uniform(20.0, 95.0), 2) for _ in range(N_SENSORS)]
pressures = [round(random.gauss(1013.25, 15.0), 2) for _ in range(N_SENSORS)]
regions = [random.choice(REGIONS) for _ in range(N_SENSORS)]
statuses = random.choices(STATUSES, weights=[0.85, 0.08, 0.04, 0.03], k=N_SENSORS)

sensor_table = pa.table({
    "sensor_id": pa.array(sensor_ids, type=pa.string()),
    "timestamp": pa.array(timestamps, type=pa.int64()),
    "temperature": pa.array(temperatures, type=pa.float64()),
    "humidity": pa.array(humidities, type=pa.float64()),
    "pressure": pa.array(pressures, type=pa.float64()),
    "region": pa.array(regions, type=pa.string()),
    "status": pa.array(statuses, type=pa.string()),
})

# Сохраняем в Parquet
parquet_path = os.path.join(DATA_DIR, "sensor_readings.parquet")
pq.write_table(sensor_table, parquet_path, compression="snappy")
print(f"  ✓ Parquet: {parquet_path} ({N_SENSORS:,} строк)")

# Сохраняем в Lance (3 версии для демонстрации версионирования)
import lance

lance_path = os.path.join(DATA_DIR, "sensor_readings.lance")

# v1: Initial insert
ds = lance.write_dataset(sensor_table, lance_path, mode="create")
print(f"  ✓ Lance v1: {lance_path} ({ds.count_rows():,} строк)")

# v2: Append 2000 строк из нового региона (arctic)
arctic_ids = [f"sensor_{i:05d}" for i in range(N_SENSORS, N_SENSORS + 2000)]
arctic_timestamps = [
    int(time.mktime((2024, 7, 1, 0, 0, 0, 0, 0, 0))) + random.randint(0, 90 * 86400)
    for _ in range(2000)
]
arctic_table = pa.table({
    "sensor_id": pa.array(arctic_ids, type=pa.string()),
    "timestamp": pa.array(arctic_timestamps, type=pa.int64()),
    "temperature": pa.array([round(random.gauss(-15.0, 10.0), 2) for _ in range(2000)], type=pa.float64()),
    "humidity": pa.array([round(random.uniform(30.0, 80.0), 2) for _ in range(2000)], type=pa.float64()),
    "pressure": pa.array([round(random.gauss(1010.0, 20.0), 2) for _ in range(2000)], type=pa.float64()),
    "region": pa.array(["arctic"] * 2000, type=pa.string()),
    "status": pa.array(random.choices(["ok", "warning"], weights=[0.9, 0.1], k=2000), type=pa.string()),
})
ds = lance.write_dataset(arctic_table, lance_path, mode="append")
print(f"  ✓ Lance v2 (append arctic): {ds.count_rows():,} строк")

# v3: Delete строк со status='error'
ds = lance.dataset(lance_path)
ds.delete("status = 'error'")
ds = lance.dataset(lance_path)
print(f"  ✓ Lance v3 (delete errors): {ds.count_rows():,} строк")

# ═══════════════════════════════════════════════════════════════
# 2. Векторный датасет: эмбеддинги товаров
# ═══════════════════════════════════════════════════════════════

print(f"\n{'=' * 60}")
print("Создание векторного датасета: embeddings")
print("=" * 60)

N_ITEMS = 5_000
VECTOR_DIM = 128
CATEGORIES = ["electronics", "clothing", "books", "food", "sports", "home", "toys", "auto"]

item_ids = list(range(1, N_ITEMS + 1))
categories = [random.choice(CATEGORIES) for _ in range(N_ITEMS)]
descriptions = [f"Товар {i} из категории {cat}" for i, cat in zip(item_ids, categories)]

# Генерируем нормализованные float32 векторы (имитация реальных эмбеддингов)
vectors_np = np.random.randn(N_ITEMS, VECTOR_DIM).astype(np.float32)
norms = np.linalg.norm(vectors_np, axis=1, keepdims=True)
vectors_np = vectors_np / norms  # L2-нормализация

# PyArrow fixed-size list для векторов
vector_type = pa.list_(pa.float32(), VECTOR_DIM)
vectors_array = pa.FixedSizeListArray.from_arrays(
    pa.array(vectors_np.flatten(), type=pa.float32()),
    list_size=VECTOR_DIM,
)

embeddings_table = pa.table({
    "item_id": pa.array(item_ids, type=pa.int64()),
    "category": pa.array(categories, type=pa.string()),
    "description": pa.array(descriptions, type=pa.string()),
    "vector": vectors_array,
})

# Сохраняем в Parquet
emb_parquet_path = os.path.join(DATA_DIR, "embeddings.parquet")
pq.write_table(embeddings_table, emb_parquet_path, compression="snappy")
print(f"  ✓ Parquet: {emb_parquet_path} ({N_ITEMS:,} строк, {VECTOR_DIM}-dim)")

# Сохраняем в Lance
emb_lance_path = os.path.join(DATA_DIR, "embeddings.lance")
ds = lance.write_dataset(embeddings_table, emb_lance_path, mode="create")
print(f"  ✓ Lance: {emb_lance_path} ({ds.count_rows():,} строк)")

# Создаём ANN-индекс (IVF_PQ) для упражнения по vector search
# Для 5000 строк хватит небольшого индекса
ds.create_index(
    "vector",
    index_type="IVF_PQ",
    num_partitions=16,
    num_sub_vectors=8,
)
print(f"  ✓ ANN-индекс IVF_PQ создан (16 partitions, 8 sub-vectors)")

# ═══════════════════════════════════════════════════════════════
# Summary
# ═══════════════════════════════════════════════════════════════

print(f"\n{'=' * 60}")
print("✅ Данные для лаборатории созданы")
print(f"{'=' * 60}")

for name, path in [
    ("sensor_readings.parquet", parquet_path),
    ("sensor_readings.lance", lance_path),
    ("embeddings.parquet", emb_parquet_path),
    ("embeddings.lance", emb_lance_path),
]:
    if os.path.isdir(path):
        total = sum(
            os.path.getsize(os.path.join(dp, fn))
            for dp, _, fns in os.walk(path)
            for fn in fns
        )
        print(f"  {name}: {total / 1024:.1f} KB (directory)")
    else:
        size = os.path.getsize(path)
        print(f"  {name}: {size / 1024:.1f} KB")
