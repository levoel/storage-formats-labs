"""
01_lance_dataset_operations.py — Операции с Lance-датасетами

Цели:
  - Создать Lance-датасет из PyArrow-таблицы и Parquet-файла
  - Освоить чтение: to_table(), to_pandas(), scanner()
  - Понять версионирование: каждая запись создаёт новую версию
  - Выполнить time travel между версиями датасета
  - Сравнить скорость чтения/записи Lance vs Parquet
"""

import os
import time

import lance
import pyarrow as pa
import pyarrow.parquet as pq
import pandas as pd

DATA_DIR = "/app/data"
WORK_DIR = "/app/data/work"
os.makedirs(WORK_DIR, exist_ok=True)


# ── Упражнение 1: Создание Lance-датасета ─────────────────────────────
print("=" * 60)
print("Упражнение 1: Создание Lance-датасета из PyArrow-таблицы")
print("=" * 60)

# Создаём простую таблицу
simple_table = pa.table({
    "id": pa.array([1, 2, 3, 4, 5], type=pa.int64()),
    "name": pa.array(["Альфа", "Бета", "Гамма", "Дельта", "Эпсилон"], type=pa.string()),
    "value": pa.array([10.5, 20.3, 30.1, 40.7, 50.2], type=pa.float64()),
})

# TODO 1: Создайте Lance-датасет из simple_table
# Используйте lance.write_dataset() с mode="create"
# Путь: WORK_DIR + "/simple.lance"
simple_path = os.path.join(WORK_DIR, "simple.lance")
ds = lance.write_dataset(simple_table, simple_path, mode="create")

print(f"\nДатасет создан: {simple_path}")
print(f"  Количество строк: {ds.count_rows()}")
print(f"  Версия: {ds.version}")
print(f"  Схема:\n{ds.schema}")


# ── Упражнение 2: Чтение данных ──────────────────────────────────────
print("\n" + "=" * 60)
print("Упражнение 2: Чтение данных из Lance-датасета")
print("=" * 60)

# Загружаем предгенерированный датасет сенсоров
sensor_path = os.path.join(DATA_DIR, "sensor_readings.lance")
sensor_ds = lance.dataset(sensor_path)

print(f"\nДатасет: {sensor_path}")
print(f"  Строк: {sensor_ds.count_rows():,}")
print(f"  Версия: {sensor_ds.version}")

# TODO 2a: Прочитайте первые 5 строк через to_table() с limit
# Hint: sensor_ds.to_table() возвращает PyArrow Table
first_five = sensor_ds.to_table(limit=5)
print(f"\nПервые 5 строк (PyArrow Table):")
print(first_five.to_pandas())

# TODO 2b: Прочитайте данные с фильтром через scanner()
# Найдите все показания из региона 'arctic' с температурой ниже -20°C
arctic_cold = sensor_ds.scanner(
    filter="region = 'arctic' AND temperature < -20.0",
    columns=["sensor_id", "temperature", "region"],
).to_table()
print(f"\nАрктические показания (< -20°C): {arctic_cold.num_rows} строк")
if arctic_cold.num_rows > 0:
    print(arctic_cold.to_pandas().head())

# TODO 2c: Конвертируйте в Pandas DataFrame
df = sensor_ds.to_table(
    columns=["region", "temperature"],
    filter="status = 'ok'",
).to_pandas()
print(f"\nСредняя температура по регионам (status=ok):")
print(df.groupby("region")["temperature"].mean().round(2))


# ── Упражнение 3: Версионирование и Time Travel ──────────────────────
print("\n" + "=" * 60)
print("Упражнение 3: Версионирование и Time Travel")
print("=" * 60)

# Датасет sensor_readings.lance имеет 3 версии (созданные generate_data.py):
# v1: 10 000 строк (initial insert)
# v2: 12 000 строк (append 2 000 arctic)
# v3: ~11 600 строк (delete status='error')

# TODO 3a: Перечислите все версии датасета
print("\nВсе версии датасета:")
for version_info in sensor_ds.versions():
    print(f"  Версия {version_info['version']}: {version_info.get('timestamp', 'N/A')}")

# TODO 3b: Откройте версию 1 и сравните количество строк
ds_v1 = lance.dataset(sensor_path, version=1)
ds_v2 = lance.dataset(sensor_path, version=2)
ds_v3 = lance.dataset(sensor_path, version=3)

print(f"\nСравнение версий:")
print(f"  v1 (initial):      {ds_v1.count_rows():,} строк")
print(f"  v2 (+ arctic):     {ds_v2.count_rows():,} строк")
print(f"  v3 (- errors):     {ds_v3.count_rows():,} строк")

# TODO 3c: Проверьте, что в v1 нет региона 'arctic'
v1_regions = ds_v1.to_table(columns=["region"]).to_pandas()["region"].unique()
v2_regions = ds_v2.to_table(columns=["region"]).to_pandas()["region"].unique()
print(f"\n  Регионы в v1: {sorted(v1_regions)}")
print(f"  Регионы в v2: {sorted(v2_regions)}")
print(f"  'arctic' в v1: {'arctic' in v1_regions}")
print(f"  'arctic' в v2: {'arctic' in v2_regions}")


# ── Упражнение 4: Append и Delete ────────────────────────────────────
print("\n" + "=" * 60)
print("Упражнение 4: Модификация датасета (Append / Delete)")
print("=" * 60)

# Работаем с копией, чтобы не портить общие данные
copy_path = os.path.join(WORK_DIR, "sensors_copy.lance")
original = lance.dataset(sensor_path)
lance.write_dataset(original.to_table(), copy_path, mode="create")
copy_ds = lance.dataset(copy_path)
print(f"\nКопия создана: {copy_ds.count_rows():,} строк, версия {copy_ds.version}")

# TODO 4a: Добавьте 500 новых строк (mode="append")
import numpy as np
new_rows = pa.table({
    "sensor_id": pa.array([f"new_sensor_{i:04d}" for i in range(500)], type=pa.string()),
    "timestamp": pa.array([1719792000 + i * 60 for i in range(500)], type=pa.int64()),
    "temperature": pa.array(np.random.normal(25.0, 5.0, 500).round(2).tolist(), type=pa.float64()),
    "humidity": pa.array(np.random.uniform(40.0, 90.0, 500).round(2).tolist(), type=pa.float64()),
    "pressure": pa.array(np.random.normal(1013.0, 10.0, 500).round(2).tolist(), type=pa.float64()),
    "region": pa.array(["lab-test"] * 500, type=pa.string()),
    "status": pa.array(["ok"] * 500, type=pa.string()),
})
copy_ds = lance.write_dataset(new_rows, copy_path, mode="append")
print(f"  После append: {copy_ds.count_rows():,} строк, версия {copy_ds.version}")

# TODO 4b: Удалите строки с region='lab-test'
copy_ds = lance.dataset(copy_path)
copy_ds.delete("region = 'lab-test'")
copy_ds = lance.dataset(copy_path)
print(f"  После delete: {copy_ds.count_rows():,} строк, версия {copy_ds.version}")


# ── Упражнение 5: Сравнение производительности Lance vs Parquet ──────
print("\n" + "=" * 60)
print("Упражнение 5: Benchmark — Lance vs Parquet (чтение/запись)")
print("=" * 60)

sensor_parquet = os.path.join(DATA_DIR, "sensor_readings.parquet")
sensor_lance = sensor_path

# TODO 5a: Замерьте время полного чтения Parquet
start = time.perf_counter()
pq_table = pq.read_table(sensor_parquet)
pq_read_time = time.perf_counter() - start
print(f"\n  Parquet полное чтение: {pq_read_time * 1000:.1f} ms ({pq_table.num_rows:,} строк)")

# TODO 5b: Замерьте время полного чтения Lance
start = time.perf_counter()
lance_table = lance.dataset(sensor_lance).to_table()
lance_read_time = time.perf_counter() - start
print(f"  Lance полное чтение:   {lance_read_time * 1000:.1f} ms ({lance_table.num_rows:,} строк)")

# TODO 5c: Замерьте время чтения с фильтром
start = time.perf_counter()
pq_filtered = pq.read_table(sensor_parquet, filters=[("region", "=", "arctic")])
pq_filter_time = time.perf_counter() - start

start = time.perf_counter()
lance_filtered = lance.dataset(sensor_lance).to_table(filter="region = 'arctic'")
lance_filter_time = time.perf_counter() - start

print(f"\n  Parquet фильтр (region=arctic): {pq_filter_time * 1000:.1f} ms ({pq_filtered.num_rows:,} строк)")
print(f"  Lance фильтр (region=arctic):   {lance_filter_time * 1000:.1f} ms ({lance_filtered.num_rows:,} строк)")

# TODO 5d: Сравните размер файлов
pq_size = os.path.getsize(sensor_parquet)
lance_size = sum(
    os.path.getsize(os.path.join(dp, fn))
    for dp, _, fns in os.walk(sensor_lance)
    for fn in fns
)
print(f"\n  Parquet размер: {pq_size / 1024:.1f} KB")
print(f"  Lance размер:   {lance_size / 1024:.1f} KB")
print(f"  Соотношение Lance/Parquet: {lance_size / pq_size:.2f}x")


# ── Задания для самостоятельной работы ────────────────────────────────
print("\n" + "=" * 60)
print("📝 Задания для самостоятельной работы:")
print("=" * 60)
print("""
1. Создайте Lance-датасет из Parquet-файла sensor_readings.parquet
   напрямую через pyarrow.parquet.read_table() → lance.write_dataset().
   Сколько версий будет у нового датасета?

2. Реализуйте time travel: прочитайте v1 и v2, сравните средние
   температуры. Как изменилась средняя после добавления arctic?

3. Выполните overwrite (mode="overwrite") датасета — что произойдёт
   с номером версии? Проверьте через ds.versions().

4. Замерьте время записи 100 000 строк в Parquet vs Lance.
   Какой формат быстрее на запись? Почему?
""")
