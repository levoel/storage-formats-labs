"""
generate_data.py — Создаёт реалистичный многотабличный датасет для Capstone Benchmarks lab.

Результат: data/ содержит три таблицы в формате Arrow IPC (Feather):
  data/orders.arrow     — 800 000 строк заказов (order_id, customer_id, product_id, quantity,
                          price, discount, total, status, region, order_date, ship_date)
  data/customers.arrow  — 100 000 строк клиентов (customer_id, name, email, country,
                          segment, registration_date, is_active)
  data/products.arrow   — 50 000 строк товаров (product_id, name, category, subcategory,
                          base_price, weight_kg, supplier, description)

Данные содержат:
  - Временные метки (int64 unix timestamps) для time travel / partitioning тестов
  - Строки разной кардинальности (category: 8 уник., name: ~50K уник.)
  - Числа с разным распределением (price: float64, quantity: int, weight_kg: float)
  - Nullable-колонки (discount, ship_date, description)
  - Boolean (is_active)

Используются во всех 5 упражнениях Capstone lab.

Запуск: python generate_data.py
"""

import os
import random
import time

import numpy as np
import pyarrow as pa
import pyarrow.feather as feather

random.seed(42)
np.random.seed(42)

DATA_DIR = "/app/data"
os.makedirs(DATA_DIR, exist_ok=True)


# ═══════════════════════════════════════════════════════════════
# 1. Справочник товаров: products (50 000 строк)
# ═══════════════════════════════════════════════════════════════

print("=" * 60)
print("Создание справочника товаров: products")
print("=" * 60)

N_PRODUCTS = 50_000

CATEGORIES = {
    "electronics":  ["smartphones", "laptops", "tablets", "audio", "cameras"],
    "clothing":     ["shirts", "pants", "shoes", "outerwear", "accessories"],
    "home":         ["furniture", "kitchen", "lighting", "decor", "bedding"],
    "books":        ["fiction", "non-fiction", "technical", "children", "comics"],
    "sports":       ["fitness", "outdoor", "team-sports", "water-sports", "cycling"],
    "food":         ["groceries", "organic", "frozen", "snacks", "beverages"],
    "toys":         ["educational", "board-games", "dolls", "construction", "remote-control"],
    "automotive":   ["parts", "accessories", "tools", "electronics", "care"],
}

SUPPLIERS = [f"supplier_{i:03d}" for i in range(1, 201)]

product_ids = list(range(1, N_PRODUCTS + 1))
categories = []
subcategories = []
for _ in range(N_PRODUCTS):
    cat = random.choice(list(CATEGORIES.keys()))
    sub = random.choice(CATEGORIES[cat])
    categories.append(cat)
    subcategories.append(sub)

product_names = [f"{sub.replace('-', ' ').title()} #{pid}" for pid, sub in zip(product_ids, subcategories)]
base_prices = [round(random.lognormvariate(3.5, 1.2), 2) for _ in range(N_PRODUCTS)]
weights = [round(random.lognormvariate(0.0, 1.0), 3) for _ in range(N_PRODUCTS)]
suppliers = [random.choice(SUPPLIERS) for _ in range(N_PRODUCTS)]

# Nullable description — 30% строк без описания
descriptions = []
for i in range(N_PRODUCTS):
    if random.random() < 0.3:
        descriptions.append(None)
    else:
        descriptions.append(f"Товар из категории {categories[i]}, подкатегория {subcategories[i]}. "
                            f"Поставщик {suppliers[i]}. Вес {weights[i]:.1f} кг.")

products_table = pa.table({
    "product_id":  pa.array(product_ids, type=pa.int64()),
    "name":        pa.array(product_names, type=pa.string()),
    "category":    pa.array(categories, type=pa.string()),
    "subcategory": pa.array(subcategories, type=pa.string()),
    "base_price":  pa.array(base_prices, type=pa.float64()),
    "weight_kg":   pa.array(weights, type=pa.float64()),
    "supplier":    pa.array(suppliers, type=pa.string()),
    "description": pa.array(descriptions, type=pa.string()),
})

products_path = os.path.join(DATA_DIR, "products.arrow")
feather.write_feather(products_table, products_path)
print(f"  ✓ products.arrow: {N_PRODUCTS:,} строк, {os.path.getsize(products_path) / 1024:.0f} KB")


# ═══════════════════════════════════════════════════════════════
# 2. Справочник клиентов: customers (100 000 строк)
# ═══════════════════════════════════════════════════════════════

print(f"\n{'=' * 60}")
print("Создание справочника клиентов: customers")
print("=" * 60)

N_CUSTOMERS = 100_000

COUNTRIES = ["US", "DE", "GB", "FR", "JP", "BR", "IN", "CA", "AU", "KR",
             "IT", "ES", "NL", "SE", "PL"]
SEGMENTS = ["enterprise", "mid-market", "startup", "individual"]

customer_ids = list(range(1, N_CUSTOMERS + 1))
first_names = [f"User_{i:06d}" for i in range(1, N_CUSTOMERS + 1)]
emails = [f"user{i}@example.com" for i in range(1, N_CUSTOMERS + 1)]
countries = random.choices(COUNTRIES, weights=[20, 12, 10, 8, 8, 7, 7, 5, 4, 4, 3, 3, 3, 3, 3],
                           k=N_CUSTOMERS)
segments = random.choices(SEGMENTS, weights=[0.15, 0.30, 0.25, 0.30], k=N_CUSTOMERS)

# Даты регистрации: 2020-01-01 — 2024-06-30
REG_START = int(time.mktime((2020, 1, 1, 0, 0, 0, 0, 0, 0)))
REG_SPAN = 4 * 365 * 86400 + 180 * 86400  # ~4.5 года
registration_dates = [REG_START + random.randint(0, REG_SPAN) for _ in range(N_CUSTOMERS)]

# is_active: 85% активных
is_active = [random.random() < 0.85 for _ in range(N_CUSTOMERS)]

customers_table = pa.table({
    "customer_id":       pa.array(customer_ids, type=pa.int64()),
    "name":              pa.array(first_names, type=pa.string()),
    "email":             pa.array(emails, type=pa.string()),
    "country":           pa.array(countries, type=pa.string()),
    "segment":           pa.array(segments, type=pa.string()),
    "registration_date": pa.array(registration_dates, type=pa.int64()),
    "is_active":         pa.array(is_active, type=pa.bool_()),
})

customers_path = os.path.join(DATA_DIR, "customers.arrow")
feather.write_feather(customers_table, customers_path)
print(f"  ✓ customers.arrow: {N_CUSTOMERS:,} строк, {os.path.getsize(customers_path) / 1024:.0f} KB")


# ═══════════════════════════════════════════════════════════════
# 3. Таблица заказов: orders (800 000 строк)
# ═══════════════════════════════════════════════════════════════

print(f"\n{'=' * 60}")
print("Создание таблицы заказов: orders")
print("=" * 60)

N_ORDERS = 800_000

REGIONS = ["us-east", "us-west", "eu-west", "eu-east", "ap-south", "ap-east"]
ORDER_STATUSES = ["completed", "shipped", "processing", "cancelled", "returned"]

order_ids = list(range(1, N_ORDERS + 1))
cust_ids = [random.randint(1, N_CUSTOMERS) for _ in range(N_ORDERS)]
prod_ids = [random.randint(1, N_PRODUCTS) for _ in range(N_ORDERS)]
quantities = [random.randint(1, 20) for _ in range(N_ORDERS)]
prices = [round(random.lognormvariate(3.0, 1.0), 2) for _ in range(N_ORDERS)]

# Nullable discount: 40% заказов со скидкой
discounts = []
for _ in range(N_ORDERS):
    if random.random() < 0.4:
        discounts.append(round(random.uniform(0.05, 0.35), 4))
    else:
        discounts.append(None)

totals = []
for i in range(N_ORDERS):
    d = discounts[i] if discounts[i] is not None else 0.0
    totals.append(round(quantities[i] * prices[i] * (1.0 - d), 2))

statuses = random.choices(ORDER_STATUSES, weights=[0.55, 0.20, 0.10, 0.10, 0.05], k=N_ORDERS)
regions = random.choices(REGIONS, weights=[25, 20, 20, 15, 10, 10], k=N_ORDERS)

# order_date: 2023-01-01 — 2024-06-30
ORDER_START = int(time.mktime((2023, 1, 1, 0, 0, 0, 0, 0, 0)))
ORDER_SPAN = 548 * 86400  # ~1.5 года
order_dates = [ORDER_START + random.randint(0, ORDER_SPAN) for _ in range(N_ORDERS)]

# Nullable ship_date: есть только для completed/shipped (75% заказов)
ship_dates = []
for i in range(N_ORDERS):
    if statuses[i] in ("completed", "shipped"):
        ship_dates.append(order_dates[i] + random.randint(86400, 14 * 86400))
    else:
        ship_dates.append(None)

orders_table = pa.table({
    "order_id":    pa.array(order_ids, type=pa.int64()),
    "customer_id": pa.array(cust_ids, type=pa.int64()),
    "product_id":  pa.array(prod_ids, type=pa.int64()),
    "quantity":    pa.array(quantities, type=pa.int32()),
    "price":       pa.array(prices, type=pa.float64()),
    "discount":    pa.array(discounts, type=pa.float64()),
    "total":       pa.array(totals, type=pa.float64()),
    "status":      pa.array(statuses, type=pa.string()),
    "region":      pa.array(regions, type=pa.string()),
    "order_date":  pa.array(order_dates, type=pa.int64()),
    "ship_date":   pa.array(ship_dates, type=pa.int64()),
})

orders_path = os.path.join(DATA_DIR, "orders.arrow")
feather.write_feather(orders_table, orders_path)
print(f"  ✓ orders.arrow: {N_ORDERS:,} строк, {os.path.getsize(orders_path) / 1024:.0f} KB")


# ═══════════════════════════════════════════════════════════════
# Summary
# ═══════════════════════════════════════════════════════════════

total_rows = N_PRODUCTS + N_CUSTOMERS + N_ORDERS
total_size = sum(os.path.getsize(os.path.join(DATA_DIR, f))
                 for f in os.listdir(DATA_DIR)
                 if os.path.isfile(os.path.join(DATA_DIR, f)))

print(f"\n{'=' * 60}")
print(f"✅ Данные для Capstone Benchmarks lab созданы")
print(f"   Строк: {total_rows:,} (orders: {N_ORDERS:,}, customers: {N_CUSTOMERS:,}, products: {N_PRODUCTS:,})")
print(f"   Размер: {total_size / (1024 * 1024):.1f} MB")
print(f"{'=' * 60}")
