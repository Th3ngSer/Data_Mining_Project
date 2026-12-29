import os
from datetime import datetime, timezone

import psycopg
from pyspark.sql import SparkSession

host = os.getenv("POSTGRES_HOST", "localhost")
port = os.getenv("POSTGRES_PORT", "5432")
database = os.getenv("POSTGRES_DB", "infrasight")
user = os.getenv("POSTGRES_USER", "infrasight")
password = os.getenv("POSTGRES_PASSWORD", "change-me-for-local-development")

jdbc_url = f"jdbc:postgresql://{host}:{port}/{database}"
properties = {"user": user, "password": password, "driver": "org.postgresql.Driver"}

with psycopg.connect(host=host, port=port, dbname=database, user=user, password=password) as connection:
    with connection.cursor() as cursor:
        cursor.execute("TRUNCATE TABLE ops.infrastructure_smoke")

spark = (
    SparkSession.builder.appName("InfraSight-PostgreSQL-Smoke")
    .master("local[2]")
    .config("spark.jars.packages", "org.postgresql:postgresql:42.7.3")
    .getOrCreate()
)

row = [(1, "pyspark-postgres-smoke", datetime.now(timezone.utc))]
dataframe = spark.createDataFrame(row, ["id", "service", "checked_at"])
dataframe.write.jdbc(jdbc_url, "ops.infrastructure_smoke", mode="append", properties=properties)

readback = spark.read.jdbc(jdbc_url, "ops.infrastructure_smoke", properties=properties)
count = readback.count()
print(f"Spark/PostgreSQL smoke test passed: {count} row(s)")
readback.show(truncate=False)

spark.stop()
