"""
01_inspect_timeline.py — Инспекция .hoodie/ директории и timeline Hudi-таблицы

Цели:
  - Понять структуру .hoodie/ директории (hoodie.properties, timeline instants)
  - Прочитать hoodie.properties и изучить ключевые параметры таблицы
  - Разобрать timeline instants: тип, timestamp, состояние (requested → inflight → completed)
  - Изучить содержимое commit-файлов (JSON с метаданными операции)
"""

import json
import os
import glob

DATA_DIR = "/app/data"
COW_PATH = os.path.join(DATA_DIR, "orders_cow")
MOR_PATH = os.path.join(DATA_DIR, "orders_mor")


# ── Упражнение 1: Структура .hoodie/ директории ────────────────────────
print("=" * 60)
print("Упражнение 1: Содержимое .hoodie/ директории (COW-таблица)")
print("=" * 60)

hoodie_dir = os.path.join(COW_PATH, ".hoodie")
all_entries = sorted(os.listdir(hoodie_dir))
print(f"\nПуть: {hoodie_dir}")
print(f"Всего записей: {len(all_entries)}\n")

for entry in all_entries:
    full_path = os.path.join(hoodie_dir, entry)
    if os.path.isdir(full_path):
        print(f"  📁 {entry}/")
    else:
        size = os.path.getsize(full_path)
        print(f"  📄 {entry}  ({size:,} bytes)")


# ── Упражнение 2: Чтение hoodie.properties ────────────────────────────
print("\n" + "=" * 60)
print("Упражнение 2: Разбор hoodie.properties")
print("=" * 60)

props_path = os.path.join(hoodie_dir, "hoodie.properties")
print(f"\nФайл: {props_path}\n")

props = {}
with open(props_path) as f:
    for line in f:
        line = line.strip()
        if line and not line.startswith("#"):
            if "=" in line:
                key, value = line.split("=", 1)
                props[key.strip()] = value.strip()

key_props = [
    "hoodie.table.name",
    "hoodie.table.type",
    "hoodie.table.version",
    "hoodie.datasource.write.recordkey.field",
    "hoodie.datasource.write.precombine.field",
    "hoodie.datasource.write.partitionpath.field",
    "hoodie.table.keygenerator.class",
    "hoodie.archival.min.commits",
    "hoodie.archival.max.commits",
    "hoodie.timeline.layout.version",
]
for key in key_props:
    value = props.get(key, "НЕ НАЙДЕНО")
    print(f"  {key}:")
    print(f"    → {value}")

print(f"\n  Всего свойств в файле: {len(props)}")


# ── Упражнение 3: Timeline instants (COW) ────────────────────────────
print("\n" + "=" * 60)
print("Упражнение 3: Timeline instants — COW-таблица")
print("=" * 60)

# Hudi timeline instants: <timestamp>.<action>[.<state>]
# Состояния: .requested → .inflight → completed (без суффикса)
instant_files = [
    f for f in os.listdir(hoodie_dir)
    if not f.startswith("hoodie.") and not f.startswith(".") and os.path.isfile(os.path.join(hoodie_dir, f))
]
instant_files.sort()

print(f"\nTimeline instants (всего {len(instant_files)}):\n")
for f in instant_files:
    size = os.path.getsize(os.path.join(hoodie_dir, f))
    parts = f.split(".")
    timestamp = parts[0] if parts else "?"
    action = parts[1] if len(parts) > 1 else "?"
    state = parts[2] if len(parts) > 2 else "completed"
    print(f"  {f}")
    print(f"    timestamp: {timestamp}  action: {action}  state: {state}  size: {size:,} bytes")


# ── Упражнение 4: Содержимое commit-файла ────────────────────────────
print("\n" + "=" * 60)
print("Упражнение 4: Разбор commit metadata (первый completed commit)")
print("=" * 60)

commit_files = sorted(glob.glob(os.path.join(hoodie_dir, "*.commit")))
if commit_files:
    first_commit = commit_files[0]
    print(f"\nФайл: {os.path.basename(first_commit)}\n")

    with open(first_commit) as f:
        content = f.read()
        try:
            commit_meta = json.loads(content)
        except json.JSONDecodeError:
            # Некоторые версии Hudi используют Avro-encoded timeline
            print("  ⚠ Содержимое не в формате JSON (возможно Avro-encoded timeline)")
            print(f"  Размер файла: {len(content):,} bytes")
            commit_meta = None

    if commit_meta:
        print(f"  operationType:         {commit_meta.get('operationType', 'N/A')}")
        print(f"  totalRecordsWritten:   {commit_meta.get('totalRecordsWritten', 'N/A')}")
        print(f"  totalUpdateRecords:    {commit_meta.get('totalUpdateRecordsWritten', 'N/A')}")
        print(f"  totalInsertRecords:    {commit_meta.get('totalInsertRecordsWritten', 'N/A')}")
        print(f"  totalBytesWritten:     {commit_meta.get('totalBytesWritten', 'N/A')}")
        print(f"  totalLogFiles:         {commit_meta.get('totalLogFilesSize', 'N/A')}")

        # Partition-level write stats
        partitions = commit_meta.get("partitionToWriteStats", {})
        print(f"\n  Партиции с записями ({len(partitions)}):")
        for partition, stats_list in list(partitions.items())[:5]:
            total_written = sum(s.get("numWrites", 0) for s in stats_list)
            print(f"    {partition}: {total_written} records в {len(stats_list)} файл(ах)")
else:
    print("  Commit-файлы не найдены")


# ── Упражнение 5: Сравнение COW и MOR timeline ──────────────────────
print("\n" + "=" * 60)
print("Упражнение 5: Сравнение timeline — COW vs MOR")
print("=" * 60)

for label, path in [("COW", COW_PATH), ("MOR", MOR_PATH)]:
    hoodie = os.path.join(path, ".hoodie")
    if not os.path.exists(hoodie):
        print(f"\n  {label}: .hoodie/ не найден")
        continue

    instants = [
        f for f in os.listdir(hoodie)
        if not f.startswith("hoodie.") and not f.startswith(".")
        and os.path.isfile(os.path.join(hoodie, f))
    ]

    # Считаем по типу action
    actions = {}
    for f in instants:
        parts = f.split(".")
        action = parts[1] if len(parts) > 1 else "unknown"
        actions[action] = actions.get(action, 0) + 1

    print(f"\n  {label} ({path}):")
    print(f"    Всего instants: {len(instants)}")
    for action, count in sorted(actions.items()):
        print(f"    {action}: {count}")


# ── Задания для самостоятельной работы ────────────────────────────────
print("\n" + "=" * 60)
print("📝 Задания для самостоятельной работы:")
print("=" * 60)
print("""
1. Найдите archived timeline (.hoodie/archived/) в COW-таблице.
   Есть ли архивные instants? Если нет — почему?
   Hint: проверьте hoodie.archival.min.commits

2. Для каждого commit подсчитайте соотношение insert vs update records.
   Какой commit содержит больше всего обновлений?

3. Сравните hoodie.properties COW и MOR таблиц.
   Какие свойства отличаются? Обратите внимание на hoodie.table.type.

4. Проверьте, содержит ли MOR-таблица deltacommit instants.
   Чем deltacommit отличается от commit в контексте Hudi timeline?
""")
