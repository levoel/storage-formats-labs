"""
03_vortex_duckdb_queries.py — Работа с Vortex через DuckDB

Цели:
  - Загрузить данные в DuckDB из Parquet
  - Конвертировать Parquet → Vortex через COPY ... TO ... (FORMAT vortex)
  - Читать Vortex-файлы через read_vortex()
  - Сравнить производительность запросов: Parquet vs Vortex
  - Сравнить размер файлов после конвертации
"""

import os
import time

import duckdb

DATA_DIR = "/app/data"
WORK_DIR = "/app/data/work"
os.makedirs(WORK_DIR, exist_ok=True)

# Путь к Parquet-файлу сенсорных данных
SENSOR_PARQUET = os.path.join(DATA_DIR, "sensor_readings.parquet")
SENSOR_VORTEX = os.path.join(WORK_DIR, "sensor_readings.vortex")
EMBEDDINGS_PARQUET = os.path.join(DATA_DIR, "embeddings.parquet")
EMBEDDINGS_VORTEX = os.path.join(WORK_DIR, "embeddings.vortex")


# ── Упражнение 1: Установка и загрузка Vortex extension ──────────────
print("=" * 60)
print("Упражнение 1: Инициализация DuckDB + Vortex extension")
print("=" * 60)

# TODO 1: Создайте DuckDB-соединение и загрузите Vortex extension
con = duckdb.connect()

# Vortex extension уже установлен в Docker-образе (INSTALL vortex)
# Нужно только загрузить его в текущее соединение
con.execute("LOAD vortex")

# Проверяем, что extension загружен
extensions = con.execute("""
    SELECT extension_name, loaded, installed
    FROM duckdb_extensions()
    WHERE extension_name = 'vortex'
""").fetchall()
print(f"\nVortex extension: {extensions}")

# Проверяем доступность функций
print("\nДоступные функции Vortex:")
vortex_funcs = con.execute("""
    SELECT function_name
    FROM duckdb_functions()
    WHERE function_name LIKE '%vortex%'
""").fetchall()
for func in vortex_funcs:
    print(f"  • {func[0]}")


# ── Упражнение 2: Чтение Parquet через DuckDB ───────────────────────
print("\n" + "=" * 60)
print("Упражнение 2: Чтение Parquet и базовая аналитика")
print("=" * 60)

# TODO 2a: Загрузите Parquet-файл и изучите схему
result = con.execute(f"""
    SELECT * FROM read_parquet('{SENSOR_PARQUET}') LIMIT 5
""").fetchdf()
print(f"\nПервые 5 строк sensor_readings.parquet:")
print(result.to_string())

# TODO 2b: Базовая аналитика
stats = con.execute(f"""
    SELECT
        COUNT(*) as total_rows,
        COUNT(DISTINCT region) as regions,
        ROUND(AVG(temperature), 2) as avg_temp,
        ROUND(MIN(temperature), 2) as min_temp,
        ROUND(MAX(temperature), 2) as max_temp
    FROM read_parquet('{SENSOR_PARQUET}')
""").fetchdf()
print(f"\nСтатистика:")
print(stats.to_string(index=False))

# Агрегация по регионам
by_region = con.execute(f"""
    SELECT
        region,
        COUNT(*) as cnt,
        ROUND(AVG(temperature), 2) as avg_temp,
        ROUND(AVG(humidity), 2) as avg_humidity
    FROM read_parquet('{SENSOR_PARQUET}')
    GROUP BY region
    ORDER BY cnt DESC
""").fetchdf()
print(f"\nПо регионам:")
print(by_region.to_string(index=False))


# ── Упражнение 3: Конвертация Parquet → Vortex ──────────────────────
print("\n" + "=" * 60)
print("Упражнение 3: Конвертация Parquet → Vortex")
print("=" * 60)

# TODO 3a: Конвертируйте sensor_readings.parquet в Vortex
# Используйте COPY ... TO ... (FORMAT vortex)
start = time.perf_counter()
con.execute(f"""
    COPY (SELECT * FROM read_parquet('{SENSOR_PARQUET}'))
    TO '{SENSOR_VORTEX}' (FORMAT vortex)
""")
convert_time = time.perf_counter() - start
print(f"\nКонвертация sensor_readings → Vortex: {convert_time * 1000:.1f} ms")

# TODO 3b: Конвертируйте embeddings.parquet (без вектор-колонки для Vortex)
# Примечание: Vortex работает с табличными данными, векторные колонки
# могут не поддерживаться — используем только скалярные поля
start = time.perf_counter()
con.execute(f"""
    COPY (
        SELECT item_id, category, description
        FROM read_parquet('{EMBEDDINGS_PARQUET}')
    )
    TO '{EMBEDDINGS_VORTEX}' (FORMAT vortex)
""")
emb_convert_time = time.perf_counter() - start
print(f"Конвертация embeddings (scalar) → Vortex: {emb_convert_time * 1000:.1f} ms")

# Размеры файлов
pq_size = os.path.getsize(SENSOR_PARQUET)
vx_size = os.path.getsize(SENSOR_VORTEX)
print(f"\n  Parquet: {pq_size / 1024:.1f} KB")
print(f"  Vortex:  {vx_size / 1024:.1f} KB")
print(f"  Ratio:   {vx_size / pq_size:.2f}x")


# ── Упражнение 4: Чтение Vortex через read_vortex() ─────────────────
print("\n" + "=" * 60)
print("Упражнение 4: Запросы к Vortex-файлам")
print("=" * 60)

# TODO 4a: Прочитайте Vortex-файл
result = con.execute(f"""
    SELECT * FROM read_vortex('{SENSOR_VORTEX}') LIMIT 5
""").fetchdf()
print(f"\nПервые 5 строк из Vortex:")
print(result.to_string())

# TODO 4b: Та же аналитика на Vortex-данных
vx_stats = con.execute(f"""
    SELECT
        COUNT(*) as total_rows,
        COUNT(DISTINCT region) as regions,
        ROUND(AVG(temperature), 2) as avg_temp
    FROM read_vortex('{SENSOR_VORTEX}')
""").fetchdf()
print(f"\nСтатистика (Vortex):")
print(vx_stats.to_string(index=False))

# TODO 4c: Фильтрация на Vortex
arctic_vx = con.execute(f"""
    SELECT region, COUNT(*) as cnt, ROUND(AVG(temperature), 2) as avg_temp
    FROM read_vortex('{SENSOR_VORTEX}')
    WHERE temperature < 0
    GROUP BY region
    ORDER BY avg_temp
""").fetchdf()
print(f"\nРегионы с отрицательной температурой (Vortex):")
print(arctic_vx.to_string(index=False))


# ── Упражнение 5: Benchmark — Parquet vs Vortex ─────────────────────
print("\n" + "=" * 60)
print("Упражнение 5: Benchmark — Parquet vs Vortex")
print("=" * 60)

def benchmark_query(con, query, n_runs=10):
    """Выполняет запрос n_runs раз, возвращает среднее время в мс."""
    times = []
    for _ in range(n_runs):
        start = time.perf_counter()
        con.execute(query).fetchall()
        times.append((time.perf_counter() - start) * 1000)
    return {
        "avg_ms": round(sum(times) / len(times), 2),
        "min_ms": round(min(times), 2),
        "max_ms": round(max(times), 2),
    }

# TODO 5a: Full scan
print("\n1. Full scan (COUNT *):")
pq_full = benchmark_query(con, f"SELECT COUNT(*) FROM read_parquet('{SENSOR_PARQUET}')")
vx_full = benchmark_query(con, f"SELECT COUNT(*) FROM read_vortex('{SENSOR_VORTEX}')")
print(f"   Parquet: {pq_full['avg_ms']:.2f} ms (min={pq_full['min_ms']}, max={pq_full['max_ms']})")
print(f"   Vortex:  {vx_full['avg_ms']:.2f} ms (min={vx_full['min_ms']}, max={vx_full['max_ms']})")

# TODO 5b: Aggregation query
print("\n2. Агрегация (AVG по регионам):")
agg_query_pq = f"""
    SELECT region, AVG(temperature), AVG(humidity), AVG(pressure)
    FROM read_parquet('{SENSOR_PARQUET}')
    GROUP BY region
"""
agg_query_vx = f"""
    SELECT region, AVG(temperature), AVG(humidity), AVG(pressure)
    FROM read_vortex('{SENSOR_VORTEX}')
    GROUP BY region
"""
pq_agg = benchmark_query(con, agg_query_pq)
vx_agg = benchmark_query(con, agg_query_vx)
print(f"   Parquet: {pq_agg['avg_ms']:.2f} ms")
print(f"   Vortex:  {vx_agg['avg_ms']:.2f} ms")

# TODO 5c: Filter query
print("\n3. Фильтр (region='arctic' AND temperature < -20):")
filter_query_pq = f"""
    SELECT COUNT(*), AVG(temperature)
    FROM read_parquet('{SENSOR_PARQUET}')
    WHERE region = 'arctic' AND temperature < -20
"""
filter_query_vx = f"""
    SELECT COUNT(*), AVG(temperature)
    FROM read_vortex('{SENSOR_VORTEX}')
    WHERE region = 'arctic' AND temperature < -20
"""
pq_filter = benchmark_query(con, filter_query_pq)
vx_filter = benchmark_query(con, filter_query_vx)
print(f"   Parquet: {pq_filter['avg_ms']:.2f} ms")
print(f"   Vortex:  {vx_filter['avg_ms']:.2f} ms")

# Итоговая таблица
print(f"""
╔══════════════════════════════╦═══════════════╦═══════════════╗
║ Запрос                       ║ Parquet (ms)  ║ Vortex (ms)   ║
╠══════════════════════════════╬═══════════════╬═══════════════╣
║ Full scan (COUNT *)          ║ {pq_full['avg_ms']:>11.2f}  ║ {vx_full['avg_ms']:>11.2f}  ║
║ Агрегация по регионам        ║ {pq_agg['avg_ms']:>11.2f}  ║ {vx_agg['avg_ms']:>11.2f}  ║
║ Фильтр + агрегация          ║ {pq_filter['avg_ms']:>11.2f}  ║ {vx_filter['avg_ms']:>11.2f}  ║
╠══════════════════════════════╬═══════════════╬═══════════════╣
║ Размер файла (KB)            ║ {pq_size / 1024:>11.1f}  ║ {vx_size / 1024:>11.1f}  ║
╚══════════════════════════════╩═══════════════╩═══════════════╝
""")

con.close()


# ── Задания для самостоятельной работы ────────────────────────────────
print("=" * 60)
print("📝 Задания для самостоятельной работы:")
print("=" * 60)
print("""
1. Создайте большой датасет (1 млн строк) через DuckDB:
   CREATE TABLE big AS SELECT * FROM range(1000000) t(i), ...
   Конвертируйте в Vortex. Как масштабируется разница?

2. Попробуйте JOIN между Parquet и Vortex файлами:
   SELECT * FROM read_parquet(...) p JOIN read_vortex(...) v ON ...
   Работает ли cross-format join?

3. Сравните сжатие: запишите один и тот же датасет в Parquet
   с разными кодеками (snappy, zstd, gzip) и в Vortex.
   Какой вариант компактнее?

4. Исследуйте, поддерживает ли Vortex сложные типы:
   STRUCT, LIST, MAP. Попробуйте сконвертировать вложенные
   данные и прочитать обратно.
""")
