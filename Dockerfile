FROM python:3.11-slim

RUN apt-get update && apt-get install -y --no-install-recommends openjdk-21-jre-headless curl && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

ENV PYSPARK_PYTHON=python3
ENV PYSPARK_DRIVER_PYTHON=python3
ENV JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64

COPY scripts ./scripts
COPY sql ./sql
COPY src ./src
COPY tests ./tests
COPY data ./data

CMD ["python3", "scripts/spark_postgres_smoke.py"]
