FROM python:3.12-slim

LABEL maintainer="Storage Formats Course"
LABEL description="Capstone Benchmarks lab — Parquet, ORC, Arrow IPC, Delta Lake, Iceberg, Lance. Комплексное сравнение форматов."

WORKDIR /app

# Системные зависимости
RUN apt-get update && \
    apt-get install -y --no-install-recommends curl jq && \
    rm -rf /var/lib/apt/lists/*

# Python-зависимости — все форматы курса в одной среде
RUN pip install --no-cache-dir \
    pyarrow>=18.0.0 \
    duckdb>=1.0.0 \
    polars>=1.0.0 \
    deltalake>=1.5.0 \
    "pyiceberg[sql-sqlite,pyarrow]>=0.11.0" \
    lance>=0.20.0 \
    pandas>=2.2.0 \
    numpy>=1.26.0

# Копируем упражнения и данные
COPY exercises/ /app/exercises/
COPY data/ /app/data/

# Генерируем тестовые данные при сборке
COPY generate_data.py /app/generate_data.py
RUN python generate_data.py

CMD ["bash"]
