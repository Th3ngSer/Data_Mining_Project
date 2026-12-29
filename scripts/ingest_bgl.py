import argparse
import hashlib
import logging
import os
import time
from pathlib import Path

import psycopg
from pyspark.sql import SparkSession
from pyspark.sql.types import LongType, StringType, StructField, StructType

ROOT = Path(__file__).resolve().parents[1]
MIGRATIONS = ROOT / "sql" / "migrations"
LOCK_KEY = 1_196_573_004
logger = logging.getLogger("infrasight.ingestion")

STAGE_SCHEMA = StructType(
    [
        StructField("source_id", StringType(), nullable=False),
        StructField("source_sha256", StringType(), nullable=False),
        StructField("line_number", LongType(), nullable=False),
        StructField("raw_line", StringType(), nullable=False),
        StructField("batch_id", StringType(), nullable=False),
    ]
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Replay BGL source lines into PostgreSQL Bronze.")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--once", action="store_true", help="Process at most one batch and exit.")
    mode.add_argument("--replay-batch", help="Idempotently reload a previously completed batch.")
    parser.add_argument("--source", type=Path, default=Path(os.getenv("BGL_SOURCE_PATH", "data/raw/BGL.log")))
    parser.add_argument("--source-id", default=os.getenv("BGL_SOURCE_ID", "bgl"))
    parser.add_argument(
        "--batch-size",
        type=int,
        default=int(os.getenv("BGL_BATCH_SIZE", "10000")),
    )
    parser.add_argument(
        "--interval-seconds",
        type=int,
        default=int(os.getenv("BGL_INTERVAL_SECONDS", "120")),
    )
    args = parser.parse_args()
    if args.batch_size < 1:
        parser.error("--batch-size must be greater than zero")
    if args.interval_seconds < 1:
        parser.error("--interval-seconds must be greater than zero")
    if not args.source_id.strip():
        parser.error("--source-id must not be empty")
    return args


def connect_database() -> psycopg.Connection:
    return psycopg.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        dbname=os.getenv("POSTGRES_DB", "infrasight"),
        user=os.getenv("POSTGRES_USER", "infrasight"),
        password=os.getenv("POSTGRES_PASSWORD", "change-me-for-local-development"),
        autocommit=True,
    )


def apply_migrations(connection: psycopg.Connection) -> None:
    for migration_path in sorted(MIGRATIONS.glob("*.sql")):
        migration = migration_path.read_text(encoding="utf-8")
        with connection.transaction():
            with connection.cursor() as cursor:
                cursor.execute(migration)


def sha256_file(path: Path) -> str:
    before = path.stat()
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    after = path.stat()
    if (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
        raise RuntimeError(f"Source changed while hashing: {path}")
    return digest.hexdigest()


def batch_identifier(source_id: str, start_line: int, end_line: int) -> str:
    identity = f"{source_id}:{start_line}:{end_line}".encode("utf-8")
    return hashlib.sha256(identity).hexdigest()[:32]


def read_lines(
    source_path: Path, start_offset: int, start_line: int, limit: int
) -> tuple[list[tuple[int, str]], int, int, bool]:
    records: list[tuple[int, str]] = []
    with source_path.open("rb") as source:
        source.seek(start_offset)
        for line_number in range(start_line, start_line + limit):
            raw_line = source.readline()
            if not raw_line:
                break
            try:
                text = raw_line.rstrip(b"\r\n").decode("utf-8")
            except UnicodeDecodeError as error:
                raise ValueError(f"Invalid UTF-8 in source line {line_number}") from error
            if "\x00" in text:
                raise ValueError(f"NUL byte is not allowed in PostgreSQL text at line {line_number}")
            records.append((line_number, text))
        next_offset = source.tell()
        eof = source.readline() == b""
    next_line = start_line + len(records)
    return records, next_offset, next_line, eof


def register_source(
    connection: psycopg.Connection, source_id: str, source_hash: str, source_path: Path
) -> None:
    with connection.transaction():
        with connection.cursor() as cursor:
            cursor.execute(
                """
                INSERT INTO ops.ingestion_sources
                    (source_id, source_sha256, source_path)
                VALUES (%s, %s, %s)
                ON CONFLICT (source_id) DO NOTHING
                """,
                (source_id, source_hash, str(source_path.resolve())),
            )
            cursor.execute(
                "SELECT source_sha256 FROM ops.ingestion_sources WHERE source_id = %s FOR UPDATE",
                (source_id,),
            )
            stored_hash = cursor.fetchone()[0].strip()
            if stored_hash != source_hash:
                raise ValueError(
                    f"Source id {source_id!r} is already registered with a different SHA-256; "
                    "use a new source id for a changed archive."
                )
            cursor.execute(
                "UPDATE ops.ingestion_sources SET source_path = %s WHERE source_id = %s",
                (str(source_path.resolve()), source_id),
            )


def start_batch(
    connection: psycopg.Connection,
    *,
    batch_id: str,
    source_id: str,
    start_line: int,
    end_line: int,
    start_offset: int,
    end_offset: int,
    row_count: int,
) -> None:
    with connection.transaction():
        with connection.cursor() as cursor:
            cursor.execute(
                """
                INSERT INTO ops.ingestion_batches
                    (batch_id, source_id, start_line, end_line, start_offset, end_offset,
                     status, row_count)
                VALUES (%s, %s, %s, %s, %s, %s, 'running', %s)
                ON CONFLICT (batch_id) DO UPDATE
                SET status = 'running',
                    start_offset = EXCLUDED.start_offset,
                    end_offset = EXCLUDED.end_offset,
                    row_count = EXCLUDED.row_count,
                    inserted_count = 0,
                    started_at = now(),
                    completed_at = NULL
                WHERE ops.ingestion_batches.status <> 'completed'
                RETURNING batch_id
                """,
                (
                    batch_id,
                    source_id,
                    start_line,
                    end_line,
                    start_offset,
                    end_offset,
                    row_count,
                ),
            )
            if cursor.fetchone() is None:
                raise RuntimeError(f"Batch {batch_id} is already completed; use --replay-batch.")


def spark_session() -> SparkSession:
    session = (
        SparkSession.builder.appName("InfraSight-Bronze-Ingestion")
        .master("local[2]")
        .config("spark.jars.packages", "org.postgresql:postgresql:42.7.3")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("WARN")
    return session


def jdbc_configuration() -> tuple[str, dict[str, str]]:
    host = os.getenv("POSTGRES_HOST", "localhost")
    port = os.getenv("POSTGRES_PORT", "5432")
    database = os.getenv("POSTGRES_DB", "infrasight")
    properties = {
        "user": os.getenv("POSTGRES_USER", "infrasight"),
        "password": os.getenv("POSTGRES_PASSWORD", "change-me-for-local-development"),
        "driver": "org.postgresql.Driver",
    }
    return f"jdbc:postgresql://{host}:{port}/{database}", properties


def write_stage(
    connection: psycopg.Connection,
    spark: SparkSession,
    records: list[tuple[int, str]],
    source_id: str,
    source_hash: str,
    batch_id: str,
) -> None:
    with connection.transaction():
        with connection.cursor() as cursor:
            cursor.execute("TRUNCATE TABLE bronze.raw_logs_stage")

    dataframe = spark.createDataFrame(
        [
            (source_id, source_hash, line_number, raw_line, batch_id)
            for line_number, raw_line in records
        ],
        schema=STAGE_SCHEMA,
    )
    jdbc_url, properties = jdbc_configuration()
    dataframe.write.jdbc(
        jdbc_url,
        "bronze.raw_logs_stage",
        mode="append",
        properties=properties,
    )


def verify_stage(
    connection: psycopg.Connection, source_id: str, start_line: int, end_line: int
) -> None:
    with connection.cursor() as cursor:
        cursor.execute(
            """
            SELECT count(*)
            FROM bronze.raw_logs_stage
            WHERE source_id = %s AND line_number BETWEEN %s AND %s
            """,
            (source_id, start_line, end_line),
        )
        staged_count = cursor.fetchone()[0]
        cursor.execute(
            """
            SELECT count(*)
            FROM bronze.raw_logs_stage s
            LEFT JOIN bronze.raw_logs b
              ON b.source_id = s.source_id AND b.line_number = s.line_number
            WHERE s.source_id = %s AND s.line_number BETWEEN %s AND %s
              AND b.line_number IS NOT NULL
              AND (b.source_sha256 <> s.source_sha256 OR b.raw_line <> s.raw_line)
            """,
            (source_id, start_line, end_line),
        )
        mismatches = cursor.fetchone()[0]
    if staged_count != end_line - start_line + 1:
        raise RuntimeError(f"Staging row count mismatch: expected {end_line - start_line + 1}, got {staged_count}")
    if mismatches:
        raise RuntimeError(f"{mismatches} staged source rows differ from existing Bronze rows")


def verify_bronze_matches_stage(
    connection: psycopg.Connection, source_id: str, start_line: int, end_line: int
) -> None:
    with connection.cursor() as cursor:
        cursor.execute(
            """
            SELECT count(*)
            FROM bronze.raw_logs_stage s
            LEFT JOIN bronze.raw_logs b
              ON b.source_id = s.source_id AND b.line_number = s.line_number
            WHERE s.source_id = %s AND s.line_number BETWEEN %s AND %s
              AND (b.line_number IS NULL OR b.source_sha256 <> s.source_sha256
                   OR b.raw_line <> s.raw_line)
            """,
            (source_id, start_line, end_line),
        )
        mismatch_count = cursor.fetchone()[0]
    if mismatch_count:
        raise RuntimeError(f"{mismatch_count} staged source rows are missing or differ in Bronze")


def commit_batch(
    connection: psycopg.Connection,
    *,
    source_id: str,
    source_hash: str,
    batch_id: str,
    start_line: int,
    end_line: int,
    start_offset: int,
    end_offset: int,
    next_line: int,
    eof: bool,
    row_count: int,
) -> int:
    with connection.transaction():
        verify_stage(connection, source_id, start_line, end_line)
        with connection.cursor() as cursor:
            cursor.execute(
                """
                INSERT INTO bronze.raw_logs
                    (source_id, source_sha256, line_number, raw_line, batch_id, ingested_at)
                SELECT source_id, source_sha256, line_number, raw_line, batch_id, ingested_at
                FROM bronze.raw_logs_stage
                WHERE source_id = %s AND line_number BETWEEN %s AND %s
                ON CONFLICT (source_id, line_number) DO NOTHING
                """,
                (source_id, start_line, end_line),
            )
            inserted_count = cursor.rowcount
            verify_bronze_matches_stage(connection, source_id, start_line, end_line)
            cursor.execute(
                """
                UPDATE ops.ingestion_sources
                SET next_line = %s, byte_offset = %s, eof = %s, updated_at = now()
                WHERE source_id = %s AND source_sha256 = %s
                  AND next_line = %s AND byte_offset = %s AND eof = false
                """,
                (next_line, end_offset, eof, source_id, source_hash, start_line, start_offset),
            )
            if cursor.rowcount != 1:
                raise RuntimeError("Source cursor changed unexpectedly; Bronze transaction rolled back.")
            cursor.execute(
                """
                UPDATE ops.ingestion_batches
                SET status = 'completed', row_count = %s, inserted_count = %s,
                    completed_at = now()
                WHERE batch_id = %s AND status = 'running'
                """,
                (row_count, inserted_count, batch_id),
            )
            if cursor.rowcount != 1:
                raise RuntimeError(f"Could not complete ingestion batch {batch_id}.")
    return inserted_count


def process_next_batch(
    connection: psycopg.Connection,
    spark: SparkSession,
    source_path: Path,
    source_id: str,
    source_hash: str,
    batch_size: int,
) -> bool:
    with connection.cursor() as cursor:
        cursor.execute(
            """
            SELECT next_line, byte_offset, eof
            FROM ops.ingestion_sources
            WHERE source_id = %s AND source_sha256 = %s
            """,
            (source_id, source_hash),
        )
        state = cursor.fetchone()
    if state is None:
        raise RuntimeError(f"Source {source_id!r} was not registered.")
    start_line, start_offset, already_eof = state
    if already_eof:
        logger.info("Source %s is already fully ingested.", source_id)
        return False

    records, end_offset, next_line, eof = read_lines(
        source_path, start_offset, start_line, batch_size
    )
    if not records:
        with connection.transaction():
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    UPDATE ops.ingestion_sources
                    SET eof = true, updated_at = now()
                    WHERE source_id = %s AND next_line = %s AND byte_offset = %s
                    """,
                    (source_id, start_line, start_offset),
                )
        logger.info("Reached end of source %s at line %s.", source_id, start_line - 1)
        return False

    end_line = next_line - 1
    batch_id = batch_identifier(source_id, start_line, end_line)
    start_batch(
        connection,
        batch_id=batch_id,
        source_id=source_id,
        start_line=start_line,
        end_line=end_line,
        start_offset=start_offset,
        end_offset=end_offset,
        row_count=len(records),
    )
    write_stage(connection, spark, records, source_id, source_hash, batch_id)
    inserted = commit_batch(
        connection,
        source_id=source_id,
        source_hash=source_hash,
        batch_id=batch_id,
        start_line=start_line,
        end_line=end_line,
        start_offset=start_offset,
        end_offset=end_offset,
        next_line=next_line,
        eof=eof,
        row_count=len(records),
    )
    logger.info(
        "Completed batch %s: lines %s-%s, rows=%s, inserted=%s, eof=%s",
        batch_id,
        start_line,
        end_line,
        len(records),
        inserted,
        eof,
    )
    return True


def replay_batch(
    connection: psycopg.Connection,
    spark: SparkSession,
    source_path: Path,
    source_hash: str,
    batch_id: str,
) -> None:
    with connection.cursor() as cursor:
        cursor.execute(
            """
            SELECT b.source_id, b.start_line, b.end_line, b.start_offset, b.end_offset,
                   b.row_count, b.status, s.source_sha256
            FROM ops.ingestion_batches b
            JOIN ops.ingestion_sources s USING (source_id)
            WHERE b.batch_id = %s
            """,
            (batch_id,),
        )
        batch = cursor.fetchone()
    if batch is None:
        raise ValueError(f"Unknown batch id: {batch_id}")
    source_id, start_line, end_line, start_offset, end_offset, row_count, status, stored_hash = batch
    if status != "completed":
        raise ValueError(f"Batch {batch_id} is not completed and cannot be replayed.")
    if stored_hash.strip() != source_hash:
        raise ValueError("The supplied source file does not match the batch's registered SHA-256.")

    records, replay_end_offset, replay_next_line, _ = read_lines(
        source_path, start_offset, start_line, row_count
    )
    if (
        len(records) != row_count
        or replay_next_line - 1 != end_line
        or replay_end_offset != end_offset
    ):
        raise ValueError("The source range no longer matches the recorded batch boundaries.")

    write_stage(connection, spark, records, source_id, source_hash, batch_id)
    with connection.transaction():
        verify_stage(connection, source_id, start_line, end_line)
        with connection.cursor() as cursor:
            cursor.execute(
                """
                INSERT INTO bronze.raw_logs
                    (source_id, source_sha256, line_number, raw_line, batch_id, ingested_at)
                SELECT source_id, source_sha256, line_number, raw_line, batch_id, ingested_at
                FROM bronze.raw_logs_stage
                WHERE source_id = %s AND line_number BETWEEN %s AND %s
                ON CONFLICT (source_id, line_number) DO NOTHING
                """,
                (source_id, start_line, end_line),
            )
            verify_bronze_matches_stage(connection, source_id, start_line, end_line)
            cursor.execute(
                """
                UPDATE ops.ingestion_batches
                SET replay_count = replay_count + 1, last_replayed_at = now()
                WHERE batch_id = %s AND status = 'completed'
                """,
                (batch_id,),
            )
            if cursor.rowcount != 1:
                raise RuntimeError(f"Could not record replay for batch {batch_id}.")
    logger.info("Replayed completed batch %s without duplicate Bronze rows.", batch_id)


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    args = parse_args()
    source_path = args.source.resolve()
    if not source_path.is_file():
        raise FileNotFoundError(f"BGL source file does not exist: {source_path}")
    source_hash = sha256_file(source_path)
    logger.info("Using source %s (sha256=%s)", source_path, source_hash)

    with connect_database() as connection:
        apply_migrations(connection)
        acquired = connection.execute("SELECT pg_try_advisory_lock(%s)", (LOCK_KEY,)).fetchone()[0]
        if not acquired:
            raise RuntimeError("Another InfraSight ingestion scheduler holds the database lock.")
        if args.replay_batch:
            spark = spark_session()
            try:
                replay_batch(connection, spark, source_path, source_hash, args.replay_batch)
            finally:
                spark.stop()
            return

        register_source(connection, args.source_id, source_hash, source_path)
        spark = spark_session()
        try:
            if args.once:
                process_next_batch(
                    connection,
                    spark,
                    source_path,
                    args.source_id,
                    source_hash,
                    args.batch_size,
                )
                return
            logger.info(
                "Scheduled BGL replay active: batch_size=%s interval_seconds=%s",
                args.batch_size,
                args.interval_seconds,
            )
            while True:
                process_next_batch(
                    connection,
                    spark,
                    source_path,
                    args.source_id,
                    source_hash,
                    args.batch_size,
                )
                time.sleep(args.interval_seconds)
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
