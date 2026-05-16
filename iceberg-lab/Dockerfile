FROM python:3.12-slim

LABEL maintainer="Storage Formats Course"
LABEL description="Apache Iceberg lab — metadata hierarchy, snapshots, time travel, hidden partitioning, schema evolution, maintenance"

WORKDIR /app

# Системные зависимости
RUN apt-get update && \
    apt-get install -y --no-install-recommends curl jq && \
    rm -rf /var/lib/apt/lists/*

# Python-зависимости
RUN pip install --no-cache-dir \
    "pyiceberg[sql-sqlite,pyarrow]>=0.11.0" \
    duckdb>=1.0.0 \
    pyarrow>=18.0.0

# Копируем упражнения и данные
COPY exercises/ /app/exercises/
COPY data/ /app/data/

# Генерируем тестовые данные при сборке
COPY generate_data.py /app/generate_data.py
RUN python generate_data.py

CMD ["bash"]
