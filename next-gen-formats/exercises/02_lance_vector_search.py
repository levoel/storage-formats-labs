"""
02_lance_vector_search.py — Векторный поиск в Lance

Цели:
  - Создать Lance-датасет с векторными эмбеддингами
  - Построить ANN-индекс (IVF_PQ) для ускоренного поиска
  - Выполнить поиск ближайших соседей через scanner(nearest=...)
  - Сравнить brute-force vs индексированный поиск
  - Применить фильтрацию (prefilter) при векторном поиске
"""

import os
import time

import lance
import numpy as np
import pyarrow as pa

np.random.seed(42)

DATA_DIR = "/app/data"
WORK_DIR = "/app/data/work"
os.makedirs(WORK_DIR, exist_ok=True)

VECTOR_DIM = 128


# ── Упражнение 1: Создание датасета с эмбеддингами ───────────────────
print("=" * 60)
print("Упражнение 1: Создание Lance-датасета с векторами")
print("=" * 60)

# Загружаем предгенерированный датасет
emb_path = os.path.join(DATA_DIR, "embeddings.lance")
ds = lance.dataset(emb_path)

print(f"\nДатасет: {emb_path}")
print(f"  Строк: {ds.count_rows():,}")
print(f"  Схема:\n{ds.schema}")

# Проверяем, что датасет содержит векторное поле
sample = ds.to_table(limit=3)
print(f"\nПример данных:")
print(sample.to_pandas()[["item_id", "category", "description"]].to_string())

# TODO 1: Создайте собственный датасет с 1000 векторами
# Используйте np.random.randn() для генерации и L2-нормализуйте
custom_vectors = np.random.randn(1000, VECTOR_DIM).astype(np.float32)
custom_vectors = custom_vectors / np.linalg.norm(custom_vectors, axis=1, keepdims=True)

custom_table = pa.table({
    "id": pa.array(range(1000), type=pa.int64()),
    "label": pa.array([f"item_{i}" for i in range(1000)], type=pa.string()),
    "vector": pa.FixedSizeListArray.from_arrays(
        pa.array(custom_vectors.flatten(), type=pa.float32()),
        list_size=VECTOR_DIM,
    ),
})

custom_path = os.path.join(WORK_DIR, "custom_vectors.lance")
custom_ds = lance.write_dataset(custom_table, custom_path, mode="create")
print(f"\n  Собственный датасет: {custom_ds.count_rows():,} строк, dim={VECTOR_DIM}")


# ── Упражнение 2: Brute-force поиск (без индекса) ───────────────────
print("\n" + "=" * 60)
print("Упражнение 2: Brute-force vector search (без индекса)")
print("=" * 60)

# Генерируем случайный запросный вектор
query_vector = np.random.randn(VECTOR_DIM).astype(np.float32)
query_vector = query_vector / np.linalg.norm(query_vector)

# TODO 2a: Выполните поиск 10 ближайших соседей на собственном датасете (без индекса)
start = time.perf_counter()
results_bf = custom_ds.to_table(
    nearest={
        "column": "vector",
        "q": query_vector,
        "k": 10,
    }
)
bf_time = time.perf_counter() - start

print(f"\nBrute-force поиск (k=10):")
print(f"  Время: {bf_time * 1000:.2f} ms")
print(f"  Результатов: {results_bf.num_rows}")
print(f"\nТоп-10 ближайших соседей:")
df_bf = results_bf.to_pandas()
print(df_bf[["id", "label", "_distance"]].to_string())


# ── Упражнение 3: Построение ANN-индекса ─────────────────────────────
print("\n" + "=" * 60)
print("Упражнение 3: Построение IVF_PQ индекса")
print("=" * 60)

# Предгенерированный embeddings.lance уже имеет индекс
# Для демонстрации создадим индекс на собственном датасете

# TODO 3: Создайте IVF_PQ индекс на custom_vectors.lance
# Параметры: num_partitions=8 (мало данных), num_sub_vectors=8
start = time.perf_counter()
custom_ds = lance.dataset(custom_path)
custom_ds.create_index(
    "vector",
    index_type="IVF_PQ",
    num_partitions=8,
    num_sub_vectors=8,
)
index_time = time.perf_counter() - start

print(f"\nIVF_PQ индекс создан:")
print(f"  Время построения: {index_time:.2f} с")
print(f"  Partitions: 8, Sub-vectors: 8")
print(f"  Сжатие: {VECTOR_DIM} float32 → {8} байт на вектор (PQ)")


# ── Упражнение 4: ANN-поиск с индексом ───────────────────────────────
print("\n" + "=" * 60)
print("Упражнение 4: Сравнение Brute-force vs ANN (с индексом)")
print("=" * 60)

# Используем предгенерированный embeddings.lance (5000 строк с индексом)
emb_ds = lance.dataset(emb_path)

# TODO 4a: Brute-force поиск на большом датасете
start = time.perf_counter()
bf_results = emb_ds.to_table(
    nearest={"column": "vector", "q": query_vector, "k": 10},
)
bf_large_time = time.perf_counter() - start

# TODO 4b: ANN-поиск с использованием индекса (nprobes управляет точностью)
# По умолчанию Lance использует индекс если он есть
start = time.perf_counter()
ann_results = emb_ds.to_table(
    nearest={"column": "vector", "q": query_vector, "k": 10},
)
ann_time = time.perf_counter() - start

print(f"\nEmbeddings датасет ({emb_ds.count_rows():,} строк):")
print(f"  Brute-force (k=10): {bf_large_time * 1000:.2f} ms")
print(f"  ANN с индексом:     {ann_time * 1000:.2f} ms")

# Сравниваем результаты: recall@10
bf_ids = set(bf_results.to_pandas()["item_id"].tolist())
ann_ids = set(ann_results.to_pandas()["item_id"].tolist())
recall = len(bf_ids & ann_ids) / len(bf_ids) if bf_ids else 0
print(f"  Recall@10: {recall:.0%} (совпадение с brute-force)")

# Множественные запросы для статистики
bf_times = []
ann_times = []
for _ in range(20):
    q = np.random.randn(VECTOR_DIM).astype(np.float32)
    q = q / np.linalg.norm(q)

    start = time.perf_counter()
    emb_ds.to_table(nearest={"column": "vector", "q": q, "k": 10})
    bf_times.append(time.perf_counter() - start)

print(f"\n  Среднее по 20 запросам: {np.mean(bf_times) * 1000:.2f} ms")
print(f"  P95:                    {np.percentile(bf_times, 95) * 1000:.2f} ms")


# ── Упражнение 5: Фильтрация при векторном поиске ────────────────────
print("\n" + "=" * 60)
print("Упражнение 5: Vector search + фильтрация (prefilter)")
print("=" * 60)

# TODO 5a: Поиск ближайших соседей ТОЛЬКО в категории 'electronics'
start = time.perf_counter()
filtered_results = emb_ds.scanner(
    nearest={"column": "vector", "q": query_vector, "k": 10},
    filter="category = 'electronics'",
    prefilter=True,
).to_table()
filter_time = time.perf_counter() - start

print(f"\nVector search с фильтром (category='electronics'):")
print(f"  Время: {filter_time * 1000:.2f} ms")
print(f"  Результатов: {filtered_results.num_rows}")
df_filtered = filtered_results.to_pandas()
print(df_filtered[["item_id", "category", "_distance"]].head(10).to_string())

# TODO 5b: Сравните prefilter=True vs prefilter=False
start = time.perf_counter()
post_filtered = emb_ds.scanner(
    nearest={"column": "vector", "q": query_vector, "k": 10},
    filter="category = 'electronics'",
    prefilter=False,
).to_table()
postfilter_time = time.perf_counter() - start

print(f"\n  prefilter=True:  {filter_time * 1000:.2f} ms, {filtered_results.num_rows} результатов")
print(f"  prefilter=False: {postfilter_time * 1000:.2f} ms, {post_filtered.num_rows} результатов")
print("""
  prefilter=True:  сначала фильтр, потом поиск → точно k результатов
  prefilter=False: сначала поиск k, потом фильтр → может быть < k
""")

# TODO 5c: Множественная фильтрация
multi_results = emb_ds.scanner(
    nearest={"column": "vector", "q": query_vector, "k": 5},
    filter="category IN ('electronics', 'books') AND item_id > 1000",
    prefilter=True,
).to_table()
print(f"  Множественный фильтр: {multi_results.num_rows} результатов")
print(multi_results.to_pandas()[["item_id", "category", "_distance"]].to_string())


# ── Задания для самостоятельной работы ────────────────────────────────
print("\n" + "=" * 60)
print("📝 Задания для самостоятельной работы:")
print("=" * 60)
print("""
1. Создайте датасет с 50 000 векторами (dim=256) и постройте
   IVF_PQ индекс. Как изменится recall@10 при увеличении
   num_partitions? Попробуйте 16, 32, 64.

2. Реализуйте batch-поиск: найдите ближайших соседей для
   100 запросных векторов за один проход. Сравните с 100
   отдельными запросами.

3. Попробуйте IVF_HNSW_SQ вместо IVF_PQ. Как меняется
   recall и latency?

4. Реализуйте «рекомендательную систему»: для заданного
   item_id найдите 10 похожих товаров (по вектору) из
   другой категории (prefilter по category != ...).
""")
