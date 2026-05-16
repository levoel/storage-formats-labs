"""
04_incremental_queries.py — Типы запросов в Hudi: snapshot, incremental, time travel

Цели:
  - Выполнить snapshot query (текущее состояние таблицы)
  - Выполнить incremental query (изменения между commit-ами)
  - Выполнить time travel query (состояние на определённый момент)
  - Использовать hudi-rs (Python) для read-only операций
  - Понять различие query types для COW и MOR таблиц
"""

import os

from pyspark.sql import SparkSession

DATA_DIR = "/app/data"
COW_PATH = os.path.join(DATA_DIR, "orders_cow")
MOR_PATH = os.path.join(DATA_DIR, "orders_mor")
HUDI_JAR = os.environ.get(
    "HUDI_BUNDLE_JAR",
    "/opt/hudi/hudi-spark3.5-bundle_2.12-1.0.1.jar",
)

spark = (
    SparkSession.builder
    .appName("HudiLabEx04")
    .master("local[*]")
    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
    .config("spark.jars", HUDI_JAR)
    .config("spark.driver.memory", "1g")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")


# ── Вспомогательные функции ───────────────────────────────────────────

def get_commit_times(table_path: str) -> list[str]:
    """Возвращает отсортированный список commit timestamps."""
    hoodie_dir = os.path.join(table_path, ".hoodie")
    commits = []
    for f in os.listdir(hoodie_dir):
        if f.endswith((".commit", ".deltacommit")):
            ts = f.split(".")[0]
            commits.append(ts)
    return sorted(commits)


# ── Упражнение 1: Snapshot query ────────────────────────────────────
print("=" * 60)
print("Упражнение 1: Snapshot query (текущее состояние)")
print("=" * 60)

df_cow = spark.read.format("hudi").load(COW_PATH)
df_mor = spark.read.format("hudi").load(MOR_PATH)

print(f"\n  COW snapshot: {df_cow.count():,} строк")
print(f"  MOR snapshot: {df_mor.count():,} строк")

# Статус-распределение
print("\n  COW — распределение по статусу:")
df_cow.groupBy("status").count().orderBy("count", ascending=False).show(10, truncate=False)

print("  MOR — распределение по статусу:")
df_mor.groupBy("status").count().orderBy("count", ascending=False).show(10, truncate=False)


# ── Упражнение 2: Incremental query ─────────────────────────────────
print("=" * 60)
print("Упражнение 2: Incremental query (изменения после commit N)")
print("=" * 60)

cow_commits = get_commit_times(COW_PATH)
print(f"\n  COW commits: {cow_commits}")

if len(cow_commits) >= 2:
    begin_time = cow_commits[0]  # После первого commit
    print(f"\n  Запрашиваем изменения после commit: {begin_time}")

    df_incremental = (
        spark.read.format("hudi")
        .option("hoodie.datasource.query.type", "incremental")
        .option("hoodie.datasource.read.begin.instanttime", begin_time)
        .load(COW_PATH)
    )

    inc_count = df_incremental.count()
    print(f"  Строк в incremental результате: {inc_count:,}")
    print(f"  (Это все изменения после первого insert)")

    # Показать, из каких commit-ов пришли записи
    print("\n  Распределение по _hoodie_commit_time:")
    df_incremental.groupBy("_hoodie_commit_time").count().orderBy("_hoodie_commit_time").show(10, truncate=False)

    # Инкрементальный запрос между двумя конкретными commit-ами
    if len(cow_commits) >= 3:
        begin = cow_commits[1]
        end = cow_commits[2]
        print(f"  Инкремент между {begin} и {end}:")

        df_range = (
            spark.read.format("hudi")
            .option("hoodie.datasource.query.type", "incremental")
            .option("hoodie.datasource.read.begin.instanttime", begin)
            .option("hoodie.datasource.read.end.instanttime", end)
            .load(COW_PATH)
        )
        print(f"    Строк: {df_range.count():,}")
else:
    print("  Недостаточно commit-ов для incremental query")


# ── Упражнение 3: Time travel query ─────────────────────────────────
print("\n" + "=" * 60)
print("Упражнение 3: Time travel — чтение прошлых версий")
print("=" * 60)

if len(cow_commits) >= 2:
    for i, ts in enumerate(cow_commits[:3]):
        df_tt = (
            spark.read.format("hudi")
            .option("as.of.instant", ts)
            .load(COW_PATH)
        )
        print(f"\n  Commit {i} ({ts}): {df_tt.count():,} строк")

        # Уникальные статусы на тот момент
        statuses = [row.status for row in df_tt.select("status").distinct().collect()]
        print(f"    Статусы: {sorted(statuses)}")
else:
    print("  Недостаточно commit-ов для time travel")


# ── Упражнение 4: MOR — read_optimized vs snapshot ──────────────────
print("\n" + "=" * 60)
print("Упражнение 4: MOR query types — read_optimized vs snapshot")
print("=" * 60)
print("""
  read_optimized — читает только base files (быстрее, но без последних upsert-ов)
  snapshot — мержит base + log files (все данные, но медленнее)
""")

# Snapshot (дефолт)
df_snapshot = spark.read.format("hudi").load(MOR_PATH)
snapshot_count = df_snapshot.count()

# Read-optimized
df_ro = (
    spark.read.format("hudi")
    .option("hoodie.datasource.query.type", "read_optimized")
    .load(MOR_PATH)
)
ro_count = df_ro.count()

print(f"\n  MOR snapshot:        {snapshot_count:,} строк")
print(f"  MOR read_optimized:  {ro_count:,} строк")
print(f"  Разница:             {snapshot_count - ro_count:,} строк (данные в log files)")


# ── Упражнение 5: hudi-rs Python library ────────────────────────────
print("\n" + "=" * 60)
print("Упражнение 5: Чтение через hudi-rs (Python, read-only)")
print("=" * 60)

try:
    import hudi

    # hudi-rs работает с file:// URI
    cow_uri = f"file://{COW_PATH}"

    ht = hudi.HudiTable(cow_uri)
    print(f"\n  hudi-rs HudiTable: {cow_uri}")
    print(f"  Schema: {ht.schema()}")

    # Чтение как PyArrow Table
    import pyarrow as pa

    batches = ht.read_snapshot()
    arrow_table = pa.Table.from_batches(batches)
    print(f"  Rows via hudi-rs: {arrow_table.num_rows:,}")
    print(f"  Columns: {arrow_table.column_names[:8]}...")

except ImportError:
    print("  hudi-rs не установлен (pip install hudi)")
except Exception as e:
    print(f"  Ошибка hudi-rs: {e}")
    print("  (hudi-rs 0.4.0 поддерживает только snapshot read)")

spark.stop()


# ── Задания для самостоятельной работы ────────────────────────────────
print("\n" + "=" * 60)
print("📝 Задания для самостоятельной работы:")
print("=" * 60)
print("""
1. Выполните incremental query на MOR-таблице. Отличается ли
   инкрементальное поведение от COW? Проверьте _hoodie_commit_time.

2. Используйте time travel на MOR, чтобы прочитать состояние
   до upsert-ов. Сколько строк было?

3. Через hudi-rs прочитайте данные с фильтром:
   ht.read_snapshot(filters=[("region", "=", "eu-west")])
   Работает ли partition pruning?

4. Сравните скорость чтения через hudi-rs vs PySpark для snapshot.
   Какой способ быстрее и почему?
""")
