import argparse
import logging
import os
from datetime import datetime, timezone

import psycopg
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

logger = logging.getLogger("infrasight.silver")
SILVER_LOCK_KEY = 1_196_573_005

BRONZE_SCHEMA = StructType([
    StructField("source_id", StringType(), False),
    StructField("line_number", LongType(), False),
    StructField("raw_line", StringType(), False),
    StructField("batch_id", StringType(), False),
])

PARSED_SCHEMA = StructType([
    StructField("valid", BooleanType(), False),
    StructField("event_time", TimestampType(), True),
    StructField("node_id", StringType(), True),
    StructField("component", StringType(), True),
    StructField("severity", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("message", StringType(), True),
    StructField("is_alert", BooleanType(), False),
    StructField("alert_category", StringType(), True),
    StructField("reason_code", StringType(), True),
    StructField("reason_detail", StringType(), True),
])

VALID_SCHEMA = StructType([
    StructField("source_id", StringType(), False),
    StructField("line_number", LongType(), False),
    StructField("batch_id", StringType(), False),
    StructField("event_time", TimestampType(), True),
    StructField("node_id", StringType(), True),
    StructField("component", StringType(), True),
    StructField("severity", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("message", StringType(), True),
    StructField("is_alert", BooleanType(), False),
    StructField("alert_category", StringType(), True),
])

REJECTED_SCHEMA = StructType([
    StructField("source_id", StringType(), False),
    StructField("line_number", LongType(), False),
    StructField("batch_id", StringType(), False),
    StructField("raw_line", StringType(), False),
    StructField("reason_code", StringType(), False),
    StructField("reason_detail", StringType(), False),
])


def parse_bgl_row(source_id: str, line_number: int, raw_line: str, batch_id: str):
    fields = raw_line.split(maxsplit=9)
    if len(fields) != 10:
        return (
            False, None, None, None, None, None, None, False, None,
            "unexpected_field_count",
            f"Expected 10 whitespace-separated fields, found {len(fields)}",
        )

    label, epoch, _date, node, _time, _repeat, event_type, component, level, message = fields
    try:
        epoch_seconds = int(epoch)
        event_time = datetime.fromtimestamp(epoch_seconds, tz=timezone.utc).replace(tzinfo=None)
    except (ValueError, OverflowError, OSError):
        return (
            False, None, None, None, None, None, None, False, None,
            "invalid_epoch",
            f"Epoch value is not an integer timestamp: {epoch}",
        )

    if not node:
        return (
            False, None, None, None, None, None, None, False, None,
            "missing_node",
            "Node field is empty",
        )

    severity = level.upper()
    is_alert = label != "-"
    return (
        True,
        event_time,
        node,
        component,
        severity,
        event_type,
        message,
        is_alert,
        None if not is_alert else label,
        None,
        None,
    )


def connect_database():
    return psycopg.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        dbname=os.getenv("POSTGRES_DB", "infrasight"),
        user=os.getenv("POSTGRES_USER", "infrasight"),
        password=os.getenv("POSTGRES_PASSWORD", "change-me-for-local-development"),
        autocommit=True,
    )


def jdbc_configuration():
    host = os.getenv("POSTGRES_HOST", "localhost")
    port = os.getenv("POSTGRES_PORT", "5432")
    database = os.getenv("POSTGRES_DB", "infrasight")
    properties = {
        "user": os.getenv("POSTGRES_USER", "infrasight"),
        "password": os.getenv("POSTGRES_PASSWORD", "change-me-for-local-development"),
        "driver": "org.postgresql.Driver",
    }
    return f"jdbc:postgresql://{host}:{port}/{database}", properties


def apply_migrations(connection):
    root = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
    migration = os.path.join(root, "sql", "migrations", "003_silver_transformation.sql")
    statements = [item.strip() for item in open(migration, encoding="utf-8").read().split(";") if item.strip()]
    with connection.transaction():
        with connection.cursor() as cursor:
            for statement in statements:
                cursor.execute(statement)


def spark_session():
    spark = (
        SparkSession.builder.appName("InfraSight-Silver-Transformation")
        .master("local[2]")
        .config("spark.jars.packages", "org.postgresql:postgresql:42.7.3")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def find_next_batch(connection):
    with connection.cursor() as cursor:
        cursor.execute(
            """
            SELECT b.batch_id
            FROM ops.ingestion_batches b
            LEFT JOIN ops.silver_batch_runs s ON s.batch_id = b.batch_id
            WHERE b.status = 'completed'
              AND s.batch_id IS NULL
            ORDER BY b.start_line
            LIMIT 1
            """
        )
        row = cursor.fetchone()
    return row[0] if row else None


def fetch_bronze_batch(connection, batch_id):
    with connection.cursor() as cursor:
        cursor.execute(
            """
            SELECT source_id, line_number, raw_line, batch_id
            FROM bronze.raw_logs
            WHERE batch_id = %s
            ORDER BY line_number
            """,
            (batch_id,),
        )
        return cursor.fetchall()


def start_silver_run(connection, batch_id):
    with connection.transaction():
        with connection.cursor() as cursor:
            cursor.execute(
                """
                INSERT INTO ops.silver_batch_runs
                    (batch_id, accepted_count, rejected_count, status)
                VALUES (%s, 0, 0, 'running')
                ON CONFLICT (batch_id) DO UPDATE
                SET status = 'running', accepted_count = 0, rejected_count = 0,
                    completed_at = NULL
                WHERE ops.silver_batch_runs.status <> 'completed'
                RETURNING batch_id
                """,
                (batch_id,),
            )
            if cursor.fetchone() is None:
                raise RuntimeError(f"Silver batch {batch_id} is already completed; use replay mode.")


def stage_and_commit(connection, spark, batch_id, bronze_rows):
    bronze_dataframe = spark.createDataFrame(bronze_rows, schema=BRONZE_SCHEMA)
    parse_udf = F.udf(parse_bgl_row, PARSED_SCHEMA)

    parsed = bronze_dataframe.withColumn(
        "parsed",
        parse_udf(
            F.col("source_id"),
            F.col("line_number"),
            F.col("raw_line"),
            F.col("batch_id"),
        ),
    )

    valid = parsed.where(F.col("parsed.valid")).select(
        F.col("source_id"),
        F.col("line_number"),
        F.col("batch_id"),
        F.col("parsed.event_time").alias("event_time"),
        F.col("parsed.node_id").alias("node_id"),
        F.col("parsed.component").alias("component"),
        F.col("parsed.severity").alias("severity"),
        F.col("parsed.event_type").alias("event_type"),
        F.col("parsed.message").alias("message"),
        F.col("parsed.is_alert").alias("is_alert"),
        F.col("parsed.alert_category").alias("alert_category"),
    )

    rejected = parsed.where(F.col("parsed.reason_code").isNotNull()).select(
        F.col("source_id"),
        F.col("line_number"),
        F.col("batch_id"),
        F.col("raw_line"),
        F.col("parsed.reason_code").alias("reason_code"),
        F.col("parsed.reason_detail").alias("reason_detail"),
    )

    valid_rows = valid.collect()
    rejected_rows = rejected.collect()

    valid_dataframe = spark.createDataFrame(valid_rows, schema=VALID_SCHEMA)
    rejected_dataframe = spark.createDataFrame(rejected_rows, schema=REJECTED_SCHEMA)

    with connection.transaction():
        with connection.cursor() as cursor:
            cursor.execute("TRUNCATE TABLE silver.logs_stage")
            cursor.execute("TRUNCATE TABLE silver.rejected_logs_stage")

    jdbc_url, properties = jdbc_configuration()
    if valid_dataframe.count():
        valid_dataframe.write.jdbc(jdbc_url, "silver.logs_stage", mode="append", properties=properties)
    if rejected_dataframe.count():
        rejected_dataframe.write.jdbc(jdbc_url, "silver.rejected_logs_stage", mode="append", properties=properties)

    accepted_count = len(valid_rows)
    rejected_count = len(rejected_rows)

    with connection.transaction():
        with connection.cursor() as cursor:
            cursor.execute(
                """
                INSERT INTO silver.logs
                    (source_id, line_number, batch_id, event_time, node_id, component,
                     severity, event_type, message, is_alert, alert_category)
                SELECT source_id, line_number, batch_id, event_time, node_id, component,
                       severity, event_type, message, is_alert, alert_category
                FROM silver.logs_stage
                ON CONFLICT (source_id, line_number) DO UPDATE
                SET batch_id = EXCLUDED.batch_id,
                    event_time = EXCLUDED.event_time,
                    node_id = EXCLUDED.node_id,
                    component = EXCLUDED.component,
                    severity = EXCLUDED.severity,
                    event_type = EXCLUDED.event_type,
                    message = EXCLUDED.message,
                    is_alert = EXCLUDED.is_alert,
                    alert_category = EXCLUDED.alert_category,
                    transformed_at = now()
                """
            )
            cursor.execute(
                """
                INSERT INTO silver.rejected_logs
                    (source_id, line_number, batch_id, raw_line, reason_code, reason_detail)
                SELECT source_id, line_number, batch_id, raw_line, reason_code, reason_detail
                FROM silver.rejected_logs_stage
                ON CONFLICT (source_id, line_number) DO UPDATE
                SET batch_id = EXCLUDED.batch_id,
                    raw_line = EXCLUDED.raw_line,
                    reason_code = EXCLUDED.reason_code,
                    reason_detail = EXCLUDED.reason_detail,
                    rejected_at = now()
                """
            )

            cursor.execute(
                """
                SELECT
                    (SELECT count(*) FROM bronze.raw_logs WHERE batch_id = %s),
                    (SELECT count(*) FROM silver.logs WHERE batch_id = %s),
                    (SELECT count(*) FROM silver.rejected_logs WHERE batch_id = %s)
                """,
                (batch_id, batch_id, batch_id),
            )
            bronze_count, silver_count, rejected_count_db = cursor.fetchone()
            if bronze_count != silver_count + rejected_count_db:
                raise RuntimeError(
                    f"Silver reconciliation failed: bronze={bronze_count}, "
                    f"silver={silver_count}, rejected={rejected_count_db}"
                )

            cursor.execute(
                """
                UPDATE ops.silver_batch_runs
                SET accepted_count = %s,
                    rejected_count = %s,
                    status = 'completed',
                    completed_at = now()
                WHERE batch_id = %s
                """,
                (accepted_count, rejected_count, batch_id),
            )

    return accepted_count, rejected_count


def replay_batch(connection, spark, batch_id):
    bronze_rows = fetch_bronze_batch(connection, batch_id)
    if not bronze_rows:
        raise ValueError(f"Batch {batch_id} has no Bronze rows or does not exist")

    with connection.cursor() as cursor:
        cursor.execute(
            "SELECT status FROM ops.silver_batch_runs WHERE batch_id = %s",
            (batch_id,),
        )
        run = cursor.fetchone()
    if run is None or run[0] != "completed":
        raise ValueError(f"Silver batch {batch_id} is not completed and cannot be replayed")

    accepted_count, rejected_count = stage_and_commit(connection, spark, batch_id, bronze_rows)
    with connection.transaction():
        with connection.cursor() as cursor:
            cursor.execute(
                """
                UPDATE ops.silver_batch_runs
                SET replay_count = replay_count + 1,
                    accepted_count = %s,
                    rejected_count = %s
                WHERE batch_id = %s AND status = 'completed'
                """,
                (accepted_count, rejected_count, batch_id),
            )
    logger.info("Replayed Silver batch %s with no duplicate source keys", batch_id)


def parse_args():
    parser = argparse.ArgumentParser(description="Transform Bronze BGL batches into Silver.")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--once", action="store_true", help="Transform at most one new completed Bronze batch")
    mode.add_argument("--replay-batch", help="Replay a completed Silver batch without duplicates")
    mode.add_argument("--all", action="store_true", help="Transform every new completed Bronze batch")
    args = parser.parse_args()
    return args


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    args = parse_args()

    with connect_database() as connection:
        apply_migrations(connection)
        acquired = connection.execute("SELECT pg_try_advisory_lock(%s)", (SILVER_LOCK_KEY,)).fetchone()[0]
        if not acquired:
            raise RuntimeError("Another InfraSight Silver transformation is running.")

        spark = spark_session()
        try:
            if args.replay_batch:
                replay_batch(connection, spark, args.replay_batch)
                return

            processed = 0
            while True:
                batch_id = find_next_batch(connection)
                if batch_id is None:
                    if processed == 0:
                        logger.info("No new completed Bronze batches to transform")
                    return

                bronze_rows = fetch_bronze_batch(connection, batch_id)
                if not bronze_rows:
                    raise RuntimeError(f"Completed Bronze batch {batch_id} contains no rows")

                start_silver_run(connection, batch_id)
                accepted_count, rejected_count = stage_and_commit(connection, spark, batch_id, bronze_rows)
                processed += 1
                logger.info(
                    "Completed Silver batch %s: accepted=%s rejected=%s",
                    batch_id,
                    accepted_count,
                    rejected_count,
                )
                if not args.all:
                    return
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
