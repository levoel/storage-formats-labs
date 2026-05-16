FROM python:3.12-slim

LABEL maintainer="Storage Formats Course"
LABEL description="Apache Hudi lab — timeline, COW vs MOR, indexing, incremental queries, table services (PySpark + hudi-rs)"

WORKDIR /app

# Системные зависимости (Java для PySpark + hudi-spark-bundle)
RUN apt-get update && \
    apt-get install -y --no-install-recommends curl jq openjdk-17-jre-headless && \
    rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

# Python-зависимости
RUN pip install --no-cache-dir \
    pyspark==3.5.4 \
    hudi==0.4.0 \
    pyarrow>=18.0.0 \
    duckdb>=1.0.0

# Загружаем hudi-spark-bundle JAR (Hudi 1.0.1, Spark 3.5, Scala 2.12)
RUN mkdir -p /opt/hudi && \
    curl -fSL "https://repo1.maven.org/maven2/org/apache/hudi/hudi-spark3.5-bundle_2.12/1.0.1/hudi-spark3.5-bundle_2.12-1.0.1.jar" \
      -o /opt/hudi/hudi-spark3.5-bundle_2.12-1.0.1.jar

ENV HUDI_BUNDLE_JAR=/opt/hudi/hudi-spark3.5-bundle_2.12-1.0.1.jar

# Копируем упражнения и данные
COPY exercises/ /app/exercises/
COPY data/ /app/data/

# Генерируем тестовые данные при сборке
COPY generate_data.py /app/generate_data.py
RUN python generate_data.py

CMD ["bash"]
