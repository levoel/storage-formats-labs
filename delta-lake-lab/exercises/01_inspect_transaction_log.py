"""
01_inspect_transaction_log.py — Чтение и разбор _delta_log/*.json

Цели:
  - Понять структуру JSON-коммитов
  - Идентифицировать типы action (add, remove, metaData, protocol, commitInfo)
  - Проанализировать protocol versioning и table features
  - Проверить file-level statistics в add-action
"""

import json
import os
import glob

TABLE_PATH = "/app/data/orders"
LOG_DIR = os.path.join(TABLE_PATH, "_delta_log")

# ── Упражнение 1: Список всех версий ──────────────────────────────────
print("=" * 60)
print("Упражнение 1: Список версий в transaction log")
print("=" * 60)

json_files = sorted(glob.glob(os.path.join(LOG_DIR, "*.json")))
print(f"\nНайдено JSON-коммитов: {len(json_files)}")
for f in json_files:
    version = os.path.basename(f).replace(".json", "")
    size = os.path.getsize(f)
    print(f"  Version {version}: {size:,} bytes")


# ── Упражнение 2: Разбор action в одном коммите ──────────────────────
print("\n" + "=" * 60)
print("Упражнение 2: Action types в каждом коммите")
print("=" * 60)

for f in json_files:
    version = os.path.basename(f).replace(".json", "")
    action_types = []
    with open(f) as fp:
        for line in fp:
            action = json.loads(line)
            action_types.extend(action.keys())

    counts = {}
    for a in action_types:
        counts[a] = counts.get(a, 0) + 1

    print(f"\n  Version {version}:")
    for action_type, count in sorted(counts.items()):
        print(f"    {action_type}: {count}")


# ── Упражнение 3: Protocol и metaData ──────────────────────────────────
print("\n" + "=" * 60)
print("Упражнение 3: Protocol и metaData из version 0")
print("=" * 60)

with open(json_files[0]) as fp:
    for line in fp:
        action = json.loads(line)
        if "protocol" in action:
            proto = action["protocol"]
            print(f"\n  Protocol:")
            print(f"    minReaderVersion:  {proto.get('minReaderVersion')}")
            print(f"    minWriterVersion:  {proto.get('minWriterVersion')}")
            print(f"    readerFeatures:    {proto.get('readerFeatures', 'N/A')}")
            print(f"    writerFeatures:    {proto.get('writerFeatures', 'N/A')}")
        if "metaData" in action:
            meta = action["metaData"]
            print(f"\n  MetaData:")
            print(f"    id:               {meta.get('id')}")
            print(f"    format:           {meta.get('format')}")
            print(f"    partitionColumns: {meta.get('partitionColumns')}")
            config = meta.get("configuration", {})
            print(f"    CDF enabled:      {config.get('delta.enableChangeDataFeed', 'false')}")


# ── Упражнение 4: File-level statistics из add-action ────────────────
print("\n" + "=" * 60)
print("Упражнение 4: File-level statistics (первые 3 add-action из v0)")
print("=" * 60)

add_count = 0
with open(json_files[0]) as fp:
    for line in fp:
        action = json.loads(line)
        if "add" in action and add_count < 3:
            add = action["add"]
            print(f"\n  File: {add['path']}")
            print(f"    size:             {add.get('size', 'N/A'):,} bytes")
            print(f"    modificationTime: {add.get('modificationTime', 'N/A')}")
            print(f"    partitionValues:  {add.get('partitionValues', {})}")

            stats_str = add.get("stats")
            if stats_str:
                stats = json.loads(stats_str)
                print(f"    numRecords:       {stats.get('numRecords')}")
                print(f"    minValues:        {json.dumps(stats.get('minValues', {}), indent=6)}")
                print(f"    maxValues:        {json.dumps(stats.get('maxValues', {}), indent=6)}")
            add_count += 1


# ── Задание: Самостоятельно ────────────────────────────────────────────
print("\n" + "=" * 60)
print("📝 Задания для самостоятельной работы:")
print("=" * 60)
print("""
1. Подсчитайте общее количество add и remove action по всем версиям.
   Сколько файлов в текущем snapshot (add - remove)?

2. Найдите коммит, в котором произошёл UPDATE (version 2).
   Сколько файлов было remove'd и сколько add'd?

3. Проверьте: есть ли checkpoint-файлы (.checkpoint.parquet)?
   Если нет — почему? (подсказка: checkpoint interval)

4. Проанализируйте stats.nullCount для колонки 'status'.
   В каких файлах есть NULL-значения?
""")
