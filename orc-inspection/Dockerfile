FROM python:3.12-slim

LABEL maintainer="Storage Formats Course"
LABEL description="ORC file inspection lab — PyArrow ORC, DuckDB"

WORKDIR /app

# Системные зависимости
RUN apt-get update && \
    apt-get install -y --no-install-recommends curl && \
    rm -rf /var/lib/apt/lists/*

# Python-зависимости (без Polars — нет ORC support)
RUN pip install --no-cache-dir \
    pyarrow>=18.0.0 \
    duckdb>=1.0.0

# Копируем упражнения и данные
COPY exercises/ /app/exercises/
COPY data/ /app/data/

# Генерируем тестовые ORC-файлы при сборке
COPY generate_data.py /app/generate_data.py
RUN python generate_data.py

CMD ["bash"]
