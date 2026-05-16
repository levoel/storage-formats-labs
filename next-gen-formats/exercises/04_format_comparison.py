"""
04_format_comparison.py — Комплексное сравнение форматов: Parquet vs Lance vs Vortex

Цели:
  - Загрузить один датасет во все три формата
  - Сравнить размер файлов
  - Сравнить время последовательного чтения (full scan)
  - Сравнить время фильтрованного чтения
  - Оценить random access (Lance vs Parquet)
  - Сравнить пропускную способность записи
  - Сформировать итоговую таблицу и обсудить trade-offs
"""

import os
import time

import duckdb
import lance
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

np.random.seed(42)

DATA_DIR = "/app/data"
WORK_DIR = "/app/data/work"
os.makedirs(WORK_DIR, exist_ok=True)


# ── Подготовка: Единый датасет для сравнения ─────────────────────────
print("=" * 60)
print("Подготовка: Создание единого датасета для сравнения")
print("=" * 60)

# Используем sensor_readings (10 000 строк)
SENSOR_PARQUET = os.path.join(DATA_DIR, "sensor_readings.parquet")
SENSOR_LANCE = os.path.join(DATA_DIR, "sensor_readings.lance")
SENSOR_VORTEX = os.path.join(WORK_DIR, "sensor_compare.vortex")

# Конвертируем в Vortex через DuckDB
con = duckdb.connect()
con.execute("LOAD vortex")
con.execute(f"""
    COPY (SELECT * FROM read_parquet('{SENSOR_PARQUET}'))
    TO '{SENSOR_VORTEX}' (FORMAT vortex)
""")
print(f"  Parquet: {SENSOR_PARQUET}")
print(f"  Lance:   {SENSOR_LANCE}")
print(f"  Vortex:  {SENSOR_VORTEX}")


# ── Упражнение 1: Сравнение размеров файлов ──────────────────────────
print("\n" + "=" * 60)
print("Упражнение 1: Размер файлов")
print("=" * 60)

def get_size_kb(path):
    """Размер файла или директории в KB."""
    if os.path.isfile(path):
        return os.path.getsize(path) / 1024
    total = sum(
        os.path.getsize(os.path.join(dp, fn))
        for dp, _, fns in os.walk(path)
        for fn in fns
    )
    return total / 1024

pq_size = get_size_kb(SENSOR_PARQUET)
lance_size = get_size_kb(SENSOR_LANCE)
vortex_size = get_size_kb(SENSOR_VORTEX)

print(f"\n  Parquet: {pq_size:.1f} KB  (baseline)")
print(f"  Lance:   {lance_size:.1f} KB  ({lance_size / pq_size:.2f}x)")
print(f"  Vortex:  {vortex_size:.1f} KB  ({vortex_size / pq_size:.2f}x)")
print("""
  Примечание:
  - Lance хранит несколько версий → больше метаданных
  - Vortex использует lightweight compression (ALP, FSST, FastLanes)
  - Parquet с Snappy — хорошо сбалансированное сжатие
""")


# ── Упражнение 2: Sequential scan (полное чтение) ───────────────────
print("=" * 60)
print("Упражнение 2: Sequential scan — полное чтение всех строк")
print("=" * 60)

N_RUNS = 10

# TODO 2a: Parquet full scan
pq_times = []
for _ in range(N_RUNS):
    start = time.perf_counter()
    t = pq.read_table(SENSOR_PARQUET)
    _ = t.num_rows  # форсируем материализацию
    pq_times.append(time.perf_counter() - start)

# TODO 2b: Lance full scan
lance_times = []
for _ in range(N_RUNS):
    start = time.perf_counter()
    ds = lance.dataset(SENSOR_LANCE)
    t = ds.to_table()
    _ = t.num_rows
    lance_times.append(time.perf_counter() - start)

# TODO 2c: Vortex full scan (через DuckDB)
vx_times = []
for _ in range(N_RUNS):
    start = time.perf_counter()
    con.execute(f"SELECT * FROM read_vortex('{SENSOR_VORTEX}')").fetchall()
    vx_times.append(time.perf_counter() - start)

print(f"\n  Sequential scan ({N_RUNS} прогонов, среднее):")
print(f"  Parquet: {np.mean(pq_times) * 1000:.2f} ms (σ={np.std(pq_times) * 1000:.2f})")
print(f"  Lance:   {np.mean(lance_times) * 1000:.2f} ms (σ={np.std(lance_times) * 1000:.2f})")
print(f"  Vortex:  {np.mean(vx_times) * 1000:.2f} ms (σ={np.std(vx_times) * 1000:.2f})")


# ── Упражнение 3: Filtered read ─────────────────────────────────────
print("\n" + "=" * 60)
print("Упражнение 3: Filtered read — чтение с предикатом")
print("=" * 60)

# TODO 3: Фильтр: region='arctic' AND temperature < -10

pq_filter_times = []
for _ in range(N_RUNS):
    start = time.perf_counter()
    t = pq.read_table(SENSOR_PARQUET, filters=[
        ("region", "=", "arctic"),
        ("temperature", "<", -10.0),
    ])
    pq_filter_times.append(time.perf_counter() - start)

lance_filter_times = []
for _ in range(N_RUNS):
    start = time.perf_counter()
    ds = lance.dataset(SENSOR_LANCE)
    t = ds.to_table(filter="region = 'arctic' AND temperature < -10.0")
    lance_filter_times.append(time.perf_counter() - start)

vx_filter_times = []
for _ in range(N_RUNS):
    start = time.perf_counter()
    con.execute(f"""
        SELECT * FROM read_vortex('{SENSOR_VORTEX}')
        WHERE region = 'arctic' AND temperature < -10
    """).fetchall()
    vx_filter_times.append(time.perf_counter() - start)

print(f"\n  Filtered read ({N_RUNS} прогонов, среднее):")
print(f"  Parquet: {np.mean(pq_filter_times) * 1000:.2f} ms")
print(f"  Lance:   {np.mean(lance_filter_times) * 1000:.2f} ms")
print(f"  Vortex:  {np.mean(vx_filter_times) * 1000:.2f} ms")
print("""
  Vortex может выполнять фильтрацию на сжатых данных
  (compressed compute) — без полной декомпрессии страницы.
  Lance поддерживает predicate pushdown на уровне fragment.
""")


# ── Упражнение 4: Random access (Lance vs Parquet) ──────────────────
print("=" * 60)
print("Упражнение 4: Random access (чтение одной строки по индексу)")
print("=" * 60)

# Lance поддерживает random access по row index — ключевое преимущество для ML
# Parquet требует чтения целого row group

random_indices = np.random.randint(0, 10000, size=100).tolist()

# TODO 4a: Lance random access через take()
lance_random_times = []
ds = lance.dataset(SENSOR_LANCE)
for idx in random_indices[:20]:
    start = time.perf_counter()
    row = ds.take([idx])
    lance_random_times.append(time.perf_counter() - start)

# TODO 4b: Parquet «random access» через фильтр по строке
# Parquet не имеет native random access — эмулируем через pyarrow
pq_table = pq.read_table(SENSOR_PARQUET)
pq_random_times = []
for idx in random_indices[:20]:
    start = time.perf_counter()
    row = pq_table.slice(idx, 1)
    pq_random_times.append(time.perf_counter() - start)

print(f"\n  Random access (20 запросов, среднее):")
print(f"  Parquet (slice):  {np.mean(pq_random_times) * 1000:.4f} ms")
print(f"  Lance (take):     {np.mean(lance_random_times) * 1000:.4f} ms")
print("""
  Примечание:
  - Parquet slice() работает на уже загруженной таблице → очень быстро
  - Lance take() читает с диска по индексу → независим от размера
  - При больших датасетах (> RAM) Lance выигрывает, т.к. Parquet
    не может удержать всю таблицу в памяти
""")


# ── Упражнение 5: Write throughput ──────────────────────────────────
print("=" * 60)
print("Упражнение 5: Пропускная способность записи")
print("=" * 60)

# Создаём датасет для записи
write_table = pq.read_table(SENSOR_PARQUET)

# TODO 5a: Запись в Parquet
pq_write_path = os.path.join(WORK_DIR, "write_test.parquet")
start = time.perf_counter()
for _ in range(5):
    pq.write_table(write_table, pq_write_path, compression="snappy")
pq_write_time = (time.perf_counter() - start) / 5

# TODO 5b: Запись в Lance
lance_write_path = os.path.join(WORK_DIR, "write_test.lance")
start = time.perf_counter()
for _ in range(5):
    lance.write_dataset(write_table, lance_write_path, mode="overwrite")
lance_write_time = (time.perf_counter() - start) / 5

# TODO 5c: Запись в Vortex (через DuckDB)
vx_write_path = os.path.join(WORK_DIR, "write_test.vortex")
start = time.perf_counter()
for _ in range(5):
    con.execute(f"""
        COPY (SELECT * FROM read_parquet('{SENSOR_PARQUET}'))
        TO '{vx_write_path}' (FORMAT vortex)
    """)
vx_write_time = (time.perf_counter() - start) / 5

rows = write_table.num_rows
print(f"\n  Write throughput ({rows:,} строк, среднее за 5 прогонов):")
print(f"  Parquet: {pq_write_time * 1000:.1f} ms ({rows / pq_write_time:,.0f} rows/sec)")
print(f"  Lance:   {lance_write_time * 1000:.1f} ms ({rows / lance_write_time:,.0f} rows/sec)")
print(f"  Vortex:  {vx_write_time * 1000:.1f} ms ({rows / vx_write_time:,.0f} rows/sec)")


# ── Итоговая таблица ─────────────────────────────────────────────────
print("\n" + "=" * 60)
print("ИТОГО: Сравнение форматов")
print("=" * 60)

print(f"""
╔══════════════════════╦═══════════════╦═══════════════╦═══════════════╗
║ Метрика              ║ Parquet       ║ Lance         ║ Vortex        ║
╠══════════════════════╬═══════════════╬═══════════════╬═══════════════╣
║ Размер файла (KB)    ║ {pq_size:>11.1f}  ║ {lance_size:>11.1f}  ║ {vortex_size:>11.1f}  ║
║ Full scan (ms)       ║ {np.mean(pq_times)*1000:>11.2f}  ║ {np.mean(lance_times)*1000:>11.2f}  ║ {np.mean(vx_times)*1000:>11.2f}  ║
║ Filtered read (ms)   ║ {np.mean(pq_filter_times)*1000:>11.2f}  ║ {np.mean(lance_filter_times)*1000:>11.2f}  ║ {np.mean(vx_filter_times)*1000:>11.2f}  ║
║ Write (ms)           ║ {pq_write_time*1000:>11.1f}  ║ {lance_write_time*1000:>11.1f}  ║ {vx_write_time*1000:>11.1f}  ║
╠══════════════════════╬═══════════════╬═══════════════╬═══════════════╣
║ Версионирование      ║      нет      ║      да       ║      нет      ║
║ Vector search        ║      нет      ║      да       ║      нет      ║
║ Random access        ║   row group   ║   O(1) row    ║      нет      ║
║ Compressed compute   ║      нет      ║      нет      ║      да       ║
╚══════════════════════╩═══════════════╩═══════════════╩═══════════════╝

Выводы:
  • Parquet — универсальный формат, максимальная совместимость
  • Lance — оптимален для ML-пайплайнов (версии + vector search + random access)
  • Vortex — перспективный формат для аналитики (compressed compute, FastLanes)

Когда что использовать:
  • Parquet → обмен данными, ETL, совместимость
  • Lance → ML datasets, feature stores, vector DBs
  • Vortex → OLAP-запросы, замена Parquet в аналитике
""")

con.close()


# ── Задания для самостоятельной работы ────────────────────────────────
print("=" * 60)
print("📝 Задания для самостоятельной работы:")
print("=" * 60)
print("""
1. Увеличьте датасет до 100 000 и 1 000 000 строк.
   Как масштабируются различия между форматами?

2. Добавьте в сравнение Arrow IPC формат (pyarrow.ipc).
   Где он находится в спектре скорость/размер?

3. Проведите бенчмарк на реальных данных: загрузите CSV
   (например, NYC Taxi dataset) и сравните все три формата
   на реальных аналитических запросах.

4. Исследуйте append-операции: добавьте по 1000 строк
   10 раз в каждый формат. Lance и Parquet поддерживают
   append, Vortex — пока нет. Как это влияет на workflow?
""")
