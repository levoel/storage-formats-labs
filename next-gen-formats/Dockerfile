FROM python:3.12-slim

LABEL maintainer="Storage Formats Course"
LABEL description="Next-Gen Formats lab — Lance dataset operations, vector search, Vortex via DuckDB, format comparison"

WORKDIR /app

# Системные зависимости (curl для диагностики)
RUN apt-get update && \
    apt-get install -y --no-install-recommends curl && \
    rm -rf /var/lib/apt/lists/*

# Python-зависимости
RUN pip install --no-cache-dir \
    lance>=0.20.0 \
    duckdb>=1.4.2 \
    pyarrow>=18.0.0 \
    polars>=1.0.0 \
    pandas>=2.2.0 \
    numpy>=1.26.0

# Устанавливаем DuckDB Vortex extension при сборке
RUN python -c "import duckdb; con = duckdb.connect(); con.execute('INSTALL vortex'); con.close()"

# Копируем упражнения и данные
COPY exercises/ /app/exercises/
COPY data/ /app/data/

# Генерируем тестовые данные при сборке
COPY generate_data.py /app/generate_data.py
RUN python generate_data.py

CMD ["bash"]
