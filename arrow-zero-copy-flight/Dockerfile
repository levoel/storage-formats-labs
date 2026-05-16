FROM python:3.12-slim

LABEL maintainer="Storage Formats Course"
LABEL description="Arrow zero-copy & Flight lab — PyArrow, DuckDB, Polars"

WORKDIR /app

# Системные зависимости
RUN apt-get update && \
    apt-get install -y --no-install-recommends curl && \
    rm -rf /var/lib/apt/lists/*

# Python-зависимости (pyarrow[flight] включает gRPC/Flight)
RUN pip install --no-cache-dir \
    "pyarrow[flight]>=18.0.0" \
    duckdb>=1.0.0 \
    polars>=1.0.0 \
    pandas>=2.0.0 \
    numpy>=1.26.0

# Копируем упражнения и данные
COPY exercises/ /app/exercises/
COPY data/ /app/data/

# Генерируем тестовые Arrow/Feather-файлы при сборке
COPY generate_data.py /app/generate_data.py
RUN python generate_data.py

CMD ["bash"]
