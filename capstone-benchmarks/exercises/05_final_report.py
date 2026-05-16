"""
Упражнение 5: Итоговый отчёт (Final Benchmark Report)
=======================================================

Цель: Собрать результаты всех предыдущих упражнений и сгенерировать
структурированный отчёт сравнения форматов.

Выходные данные:
  1. JSON-отчёт: data/final_report.json — все метрики в одном файле
  2. Текстовый отчёт — печатается в консоль с таблицами и выводами
  3. Рекомендации — scoring по 5 критериям для каждого формата

Критерии оценки:
  - Storage efficiency (размер файла с zstd)
  - Read performance (full scan + filtered scan)
  - Write performance (initial write time)
  - Feature richness (time travel, schema evolution, ACID)
  - Ecosystem support (DuckDB, Spark, Trino совместимость)

Запуск: python exercises/05_final_report.py
  (требует предварительного запуска exercises 01-04)
"""

import os
import json
import sys

RESULTS_DIR = "/app/data/scan_results"
REPORT_PATH = "/app/data/final_report.json"


def load_results(filename):
    """Загружаем JSON с результатами упражнения."""
    path = os.path.join(RESULTS_DIR, filename)
    if not os.path.exists(path):
        return None
    with open(path) as f:
        return json.load(f)


# ═══════════════════════════════════════════════════════════════
# Сбор результатов из упражнений 01-04
# ═══════════════════════════════════════════════════════════════

print("=" * 70)
print("CAPSTONE BENCHMARK REPORT — Сводный отчёт")
print("=" * 70)

scan_results = load_results("scan_performance.json")
table_results = load_results("table_format_comparison.json")
encoding_results = load_results("encoding_compression.json")

missing = []
if scan_results is None:
    missing.append("02_scan_performance.py → scan_performance.json")
if table_results is None:
    missing.append("03_table_format_comparison.py → table_format_comparison.json")
if encoding_results is None:
    missing.append("04_encoding_compression_interaction.py → encoding_compression.json")

if missing:
    print("\n⚠ Не все упражнения выполнены. Отсутствуют результаты:")
    for m in missing:
        print(f"  - {m}")
    print("\nЗапустите недостающие упражнения перед генерацией отчёта.")
    print("Отчёт будет сгенерирован с имеющимися данными.\n")


# ═══════════════════════════════════════════════════════════════
# Раздел 1: Storage Efficiency
# ═══════════════════════════════════════════════════════════════

print(f"\n{'=' * 70}")
print("РАЗДЕЛ 1: Storage Efficiency (размер файлов)")
print("=" * 70)

# Размеры файлов из упражнения 01 (через filesystem scan)
FORMAT_DIR = "/app/data/format_comparison"

if os.path.exists(FORMAT_DIR):
    files = {}
    for f in sorted(os.listdir(FORMAT_DIR)):
        path = os.path.join(FORMAT_DIR, f)
        if os.path.isdir(path):
            size = sum(os.path.getsize(os.path.join(dp, fn))
                       for dp, _, fns in os.walk(path) for fn in fns)
        else:
            size = os.path.getsize(path)
        files[f] = size

    print(f"\n  {'Файл':35s} | {'Размер':>12s} | {'Ratio':>8s}")
    print(f"  {'-'*35}-+-{'-'*12}-+-{'-'*8}")

    baseline = files.get("parquet_zstd.parquet", 1)
    for name, size in sorted(files.items(), key=lambda x: x[1]):
        ratio = size / baseline
        if size >= 1024 * 1024:
            size_str = f"{size / (1024 * 1024):.2f} MB"
        else:
            size_str = f"{size / 1024:.1f} KB"
        print(f"  {name:35s} | {size_str:>12s} | {ratio:>6.2f}x")
else:
    print("  ⚠ Нет данных из упражнения 01. Запустите 01_format_size_comparison.py")


# ═══════════════════════════════════════════════════════════════
# Раздел 2: Read Performance
# ═══════════════════════════════════════════════════════════════

print(f"\n{'=' * 70}")
print("РАЗДЕЛ 2: Read Performance (время сканирования)")
print("=" * 70)

if scan_results:
    for test_name, results in scan_results.items():
        print(f"\n  {test_name}:")
        for fmt, data in sorted(results.items(), key=lambda x: x[1].get("time_s", 0)):
            t = data.get("time_s", 0)
            rows = data.get("rows", "N/A")
            print(f"    {fmt:20s} | {t:>8.4f}s | {rows:>10} строк")
else:
    print("  ⚠ Нет данных. Запустите 02_scan_performance.py")


# ═══════════════════════════════════════════════════════════════
# Раздел 3: Table Format Features
# ═══════════════════════════════════════════════════════════════

print(f"\n{'=' * 70}")
print("РАЗДЕЛ 3: Table Format Features (Delta Lake vs Iceberg)")
print("=" * 70)

if table_results:
    print(f"\n  {'Операция':25s} | {'Delta Lake':>12s} | {'Iceberg':>12s}")
    print(f"  {'-'*25}-+-{'-'*12}-+-{'-'*12}")

    for metric in ["initial_write", "append", "time_travel"]:
        d_val = table_results.get("delta_lake", {}).get(metric, 0)
        i_val = table_results.get("iceberg", {}).get(metric, 0)
        print(f"  {metric:25s} | {d_val:>10.3f}s | {i_val:>10.3f}s")

    d_meta = table_results.get("delta_lake", {}).get("metadata_bytes", 0) / 1024
    i_meta = table_results.get("iceberg", {}).get("metadata_bytes", 0) / 1024
    print(f"  {'metadata (KB)':25s} | {d_meta:>10.1f}  | {i_meta:>10.1f} ")
else:
    print("  ⚠ Нет данных. Запустите 03_table_format_comparison.py")


# ═══════════════════════════════════════════════════════════════
# Раздел 4: Encoding Optimization Impact
# ═══════════════════════════════════════════════════════════════

print(f"\n{'=' * 70}")
print("РАЗДЕЛ 4: Encoding Optimization Impact")
print("=" * 70)

if encoding_results:
    baseline_data = encoding_results.get("baseline", {})
    percolumn_data = encoding_results.get("per_column_encoding", {})

    if baseline_data and percolumn_data:
        print(f"\n  {'Config':35s} | {'Size':>12s} | {'vs default':>10s}")
        print(f"  {'-'*35}-+-{'-'*12}-+-{'-'*10}")

        ref_size = baseline_data.get("baseline_zstd.parquet", {}).get("size_bytes", 1)

        for name, data in {**baseline_data, **percolumn_data}.items():
            size = data["size_bytes"]
            ratio = size / ref_size
            if size >= 1024 * 1024:
                size_str = f"{size / (1024*1024):.2f} MB"
            else:
                size_str = f"{size / 1024:.1f} KB"
            print(f"  {name:35s} | {size_str:>12s} | {ratio:>8.2f}x")
else:
    print("  ⚠ Нет данных. Запустите 04_encoding_compression_interaction.py")


# ═══════════════════════════════════════════════════════════════
# Раздел 5: Format Scoring Matrix
# ═══════════════════════════════════════════════════════════════

print(f"\n{'=' * 70}")
print("РАЗДЕЛ 5: Format Scoring Matrix (1-5 баллов)")
print("=" * 70)

# Экспертная оценка на основе результатов курса
# Студенты должны скорректировать на основе своих замеров
scoring = {
    "Parquet": {
        "storage_efficiency": 5,  # Лучшее сжатие с encoding + compression
        "read_performance":   4,  # Predicate pushdown, column pruning
        "write_performance":  4,  # Быстрая запись, батчевая
        "feature_richness":   2,  # Нет time travel, нет ACID (только файл)
        "ecosystem_support":  5,  # Де-факто стандарт, поддержка везде
    },
    "ORC": {
        "storage_efficiency": 4,  # Хорошее сжатие, bloom filters
        "read_performance":   4,  # Predicate pushdown, SARG
        "write_performance":  3,  # Медленнее Parquet (stripe footer overhead)
        "feature_richness":   2,  # ACID через Hive ACID, не нативно
        "ecosystem_support":  3,  # Hive/Spark, но Parquet доминирует
    },
    "Arrow IPC": {
        "storage_efficiency": 2,  # Нет encoding, опциональная компрессия
        "read_performance":   5,  # Zero-copy десериализация
        "write_performance":  5,  # Минимальный overhead записи
        "feature_richness":   1,  # Транспортный формат, не хранилище
        "ecosystem_support":  3,  # Растущий, но нишевый
    },
    "Lance": {
        "storage_efficiency": 4,  # Хорошее внутреннее сжатие
        "read_performance":   4,  # Random access, vector search
        "write_performance":  4,  # Быстрая запись, versioning
        "feature_richness":   4,  # Versions, vector index, deletes
        "ecosystem_support":  2,  # Молодой проект, LanceDB
    },
    "Delta Lake": {
        "storage_efficiency": 4,  # Parquet + metadata overhead
        "read_performance":   4,  # Data skipping, z-order
        "write_performance":  3,  # Transaction log overhead
        "feature_richness":   5,  # Time travel, ACID, schema evolution, CDF
        "ecosystem_support":  5,  # Spark, DuckDB, Polars, Trino
    },
    "Iceberg": {
        "storage_efficiency": 4,  # Parquet + manifest overhead
        "read_performance":   4,  # Hidden partitioning, metadata filtering
        "write_performance":  3,  # Manifest rewrite overhead
        "feature_richness":   5,  # Snapshots, partition evolution, schema evolution
        "ecosystem_support":  5,  # Spark, Trino, Flink, DuckDB
    },
}

criteria = ["storage_efficiency", "read_performance", "write_performance",
            "feature_richness", "ecosystem_support"]

header = f"  {'Format':12s}" + "".join(f" | {c[:7]:>7s}" for c in criteria) + " | {'Total':>5s}"
print(f"\n  {'Format':12s} | {'storage':>7s} | {'read':>7s} | {'write':>7s} | {'feature':>7s} | {'ecosys':>7s} | {'Total':>5s}")
print(f"  {'-'*12}-+-{'-'*7}-+-{'-'*7}-+-{'-'*7}-+-{'-'*7}-+-{'-'*7}-+-{'-'*5}")

for fmt, scores in sorted(scoring.items(), key=lambda x: -sum(x[1].values())):
    total = sum(scores.values())
    row = f"  {fmt:12s}"
    for c in criteria:
        row += f" | {'★' * scores[c]:>7s}"
    row += f" | {total:>5d}"
    print(row)

# TODO: Скорректируйте оценки на основе ВАШИХ измерений из упражнений 01-04.
#       Экспертные оценки выше — стартовая точка, не финальный ответ.

# TODO: Добавьте колонку "Рекомендованный use-case" для каждого формата:
#       - Parquet: Data lake storage, analytics
#       - ORC: Hive-экосистема, heavy ETL
#       - Arrow IPC: IPC, caching, short-lived data
#       - Lance: ML pipelines, vector search
#       - Delta Lake: Lakehouse, streaming + batch
#       - Iceberg: Multi-engine analytics, data mesh


# ═══════════════════════════════════════════════════════════════
# Генерация JSON-отчёта
# ═══════════════════════════════════════════════════════════════

report = {
    "title": "Capstone Benchmark Report — Storage Formats Comparison",
    "format_scoring": scoring,
    "scan_performance": scan_results or {},
    "table_format_comparison": table_results or {},
    "encoding_optimization": encoding_results or {},
}

with open(REPORT_PATH, "w") as f:
    json.dump(report, f, indent=2, ensure_ascii=False, default=str)

print(f"\n{'=' * 70}")
print(f"✅ Итоговый отчёт сохранён: {REPORT_PATH}")
print(f"{'=' * 70}")
print(f"\nСтруктура отчёта:")
print(f"  format_scoring         — экспертная оценка по 5 критериям")
print(f"  scan_performance       — результаты сканирования (ex. 02)")
print(f"  table_format_comparison — Delta vs Iceberg (ex. 03)")
print(f"  encoding_optimization  — encoding × compression (ex. 04)")
