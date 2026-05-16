"""
02_cow_vs_mor_writes.py — Сравнение файловых структур COW и MOR таблиц

Цели:
  - Понять различие в файловой структуре COW vs MOR после одинаковых операций
  - Увидеть base files (Parquet) в COW и log files (.log) в MOR
  - Измерить разницу в объёме данных и количестве файлов
  - Разобрать FileGroup/FileSlice модель на реальных файлах
"""

import os
import glob

from pyspark.sql import SparkSession

DATA_DIR = "/app/data"
COW_PATH = os.path.join(DATA_DIR, "orders_cow")
MOR_PATH = os.path.join(DATA_DIR, "orders_mor")
HUDI_JAR = os.environ.get(
    "HUDI_BUNDLE_JAR",
    "/opt/hudi/hudi-spark3.5-bundle_2.12-1.0.1.jar",
)


def get_spark() -> SparkSession:
    """Создаёт SparkSession с Hudi."""
    return (
        SparkSession.builder
        .appName("HudiLabEx02")
        .master("local[*]")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
        .config("spark.jars", HUDI_JAR)
        .config("spark.driver.memory", "1g")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def scan_data_files(table_path: str) -> dict:
    """Сканирует data-файлы в таблице, разделяя на base и log."""
    base_files = []
    log_files = []

    for root, dirs, files in os.walk(table_path):
        # Пропускаем .hoodie/ директорию
        if ".hoodie" in root:
            continue
        for f in files:
            full_path = os.path.join(root, f)
            size = os.path.getsize(full_path)
            rel_path = os.path.relpath(full_path, table_path)

            if f.endswith(".parquet"):
                base_files.append({"path": rel_path, "size": size, "name": f})
            elif ".log." in f:
                log_files.append({"path": rel_path, "size": size, "name": f})

    return {"base": base_files, "log": log_files}


# ── Упражнение 1: Обзор файловой структуры ──────────────────────────
print("=" * 60)
print("Упражнение 1: Файловая структура COW vs MOR")
print("=" * 60)

for label, path in [("COW", COW_PATH), ("MOR", MOR_PATH)]:
    files = scan_data_files(path)
    total_base_size = sum(f["size"] for f in files["base"])
    total_log_size = sum(f["size"] for f in files["log"])

    print(f"\n  {label} ({path}):")
    print(f"    Base files (Parquet): {len(files['base'])}  ({total_base_size:,} bytes)")
    print(f"    Log files:           {len(files['log'])}  ({total_log_size:,} bytes)")
    print(f"    Итого:               {len(files['base']) + len(files['log'])} файлов, "
          f"{total_base_size + total_log_size:,} bytes")


# ── Упражнение 2: Анатомия FileGroup в COW ──────────────────────────
print("\n" + "=" * 60)
print("Упражнение 2: FileGroup в COW-таблице")
print("=" * 60)
print("""
В COW каждый upsert создаёт НОВЫЙ base file с тем же FileGroup ID.
FileGroup ID — это UUID-часть имени файла перед временной меткой.
""")

cow_files = scan_data_files(COW_PATH)
# Парсим FileGroup ID из имён: <fileGroupId>-<writeToken>_<timestamp>.parquet
file_groups = {}
for f in cow_files["base"]:
    name = f["name"]
    # Hudi file name: <fileId>_<writeToken>_<timestamp>.parquet
    parts = name.split("_")
    if len(parts) >= 3:
        file_id = parts[0]
        if file_id not in file_groups:
            file_groups[file_id] = []
        file_groups[file_id].append(f)

print(f"  Уникальных FileGroup: {len(file_groups)}")
print(f"  Всего base files: {len(cow_files['base'])}")

# Показать группы с несколькими версиями
multi_version = {k: v for k, v in file_groups.items() if len(v) > 1}
if multi_version:
    print(f"\n  FileGroup с несколькими версиями (upsert): {len(multi_version)}")
    for fg_id, files in list(multi_version.items())[:3]:
        print(f"\n    FileGroup: {fg_id[:12]}...")
        for f in sorted(files, key=lambda x: x["name"]):
            print(f"      {f['name']}  ({f['size']:,} bytes)")
else:
    print("\n  Все FileGroup содержат по одной версии (insert only)")


# ── Упражнение 3: Log файлы в MOR ────────────────────────────────────
print("\n" + "=" * 60)
print("Упражнение 3: Base + Log файлы в MOR-таблице")
print("=" * 60)
print("""
В MOR обновления записываются в log файлы (.log.), а не перезаписывают base file.
Каждый log file привязан к FileGroup через FileGroup ID в имени файла.
""")

mor_files = scan_data_files(MOR_PATH)

print(f"  Base files: {len(mor_files['base'])}")
for f in mor_files["base"][:5]:
    print(f"    📄 {f['path']}  ({f['size']:,} bytes)")

print(f"\n  Log files: {len(mor_files['log'])}")
for f in mor_files["log"][:5]:
    print(f"    📝 {f['path']}  ({f['size']:,} bytes)")


# ── Упражнение 4: Чтение данных через Spark ─────────────────────────
print("\n" + "=" * 60)
print("Упражнение 4: Чтение COW и MOR через PySpark")
print("=" * 60)

spark = get_spark()
spark.sparkContext.setLogLevel("WARN")

for label, path in [("COW", COW_PATH), ("MOR", MOR_PATH)]:
    df = spark.read.format("hudi").load(path)
    row_count = df.count()
    partitions = df.select("region").distinct().count()

    # Hudi metadata columns
    hudi_cols = [c for c in df.columns if c.startswith("_hoodie_")]

    print(f"\n  {label}:")
    print(f"    Rows: {row_count:,}")
    print(f"    Партиций (region): {partitions}")
    print(f"    Hudi metadata columns: {hudi_cols}")

    # Показать пример метаданных
    sample = df.select("_hoodie_commit_time", "_hoodie_record_key", "_hoodie_file_name",
                        "order_id", "status").limit(3).collect()
    print(f"\n    Пример записей:")
    for row in sample:
        print(f"      commit={row._hoodie_commit_time}  key={row._hoodie_record_key}  "
              f"order_id={row.order_id}  status={row.status}")

spark.stop()


# ── Задания для самостоятельной работы ────────────────────────────────
print("\n" + "=" * 60)
print("📝 Задания для самостоятельной работы:")
print("=" * 60)
print("""
1. Подсчитайте write amplification: для COW сравните суммарный размер
   base files с размером логических данных (row_count * avg_row_size).

2. Для MOR-таблицы: какая доля обновлений находится в log files?
   Посчитайте соотношение log_bytes / (base_bytes + log_bytes).

3. Создайте через PySpark новый upsert в COW-таблицу (100 строк).
   Сколько base files было перезаписано? Сколько новых создано?

4. Проверьте: если читать MOR-таблицу через
   spark.read.format("hudi").option("hoodie.datasource.query.type", "read_optimized"),
   отличается ли количество строк от snapshot чтения?
""")
