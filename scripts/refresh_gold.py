import argparse
import logging
import os

import psycopg

logger = logging.getLogger("infrasight.gold")
GOLD_LOCK_KEY = 1196573006


def connect_database():
    return psycopg.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        dbname=os.getenv("POSTGRES_DB", "infrasight"),
        user=os.getenv("POSTGRES_USER", "infrasight"),
        password=os.getenv("POSTGRES_PASSWORD", "change-me-for-local-development"),
        autocommit=True,
    )


def apply_migration(connection):
    migration_path = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "sql", "migrations", "004_gold_marts.sql"))
    sql = open(migration_path, encoding="utf-8").read()
    with connection.transaction():
        with connection.cursor() as cursor:
            cursor.execute(sql)


def refresh_gold(connection):
    with connection.transaction():
        with connection.cursor() as cursor:
            cursor.execute(
                """
                INSERT INTO gold.refresh_runs (status, started_at)
                VALUES ('running', now())
                RETURNING refresh_id
                """
            )
            refresh_id = cursor.fetchone()[0]

            try:
                cursor.execute("TRUNCATE TABLE gold.hourly_log_stats")
                cursor.execute("TRUNCATE TABLE gold.node_hourly_stats")
                cursor.execute("TRUNCATE TABLE gold.event_pattern_stats")
                cursor.execute("TRUNCATE TABLE gold.pipeline_run_summary")

                cursor.execute(
                    """
                    INSERT INTO gold.hourly_log_stats
                        (hour_start, log_count, alert_count, error_count,
                         alert_rate, error_rate)
                    SELECT
                        date_trunc('hour', event_time) AS hour_start,
                        count(*) AS log_count,
                        count(*) FILTER (WHERE is_alert) AS alert_count,
                        count(*) FILTER (WHERE upper(severity) IN ('ERROR', 'FATAL', 'SEVERE', 'FAILURE')) AS error_count,
                        CASE WHEN count(*) = 0 THEN NULL
                             ELSE count(*) FILTER (WHERE is_alert)::numeric / count(*) END,
                        CASE WHEN count(*) = 0 THEN NULL
                             ELSE count(*) FILTER (WHERE upper(severity) IN ('ERROR', 'FATAL', 'SEVERE', 'FAILURE'))::numeric / count(*) END
                    FROM silver.logs
                    WHERE event_time IS NOT NULL
                    GROUP BY date_trunc('hour', event_time)
                    """
                )

                cursor.execute(
                    """
                    INSERT INTO gold.node_hourly_stats
                        (hour_start, node_id, log_count, alert_count, error_count,
                         alert_rate, error_rate)
                    SELECT
                        date_trunc('hour', event_time) AS hour_start,
                        coalesce(node_id, 'UNKNOWN') AS node_id,
                        count(*) AS log_count,
                        count(*) FILTER (WHERE is_alert) AS alert_count,
                        count(*) FILTER (WHERE upper(severity) IN ('ERROR', 'FATAL', 'SEVERE', 'FAILURE')) AS error_count,
                        CASE WHEN count(*) = 0 THEN NULL
                             ELSE count(*) FILTER (WHERE is_alert)::numeric / count(*) END,
                        CASE WHEN count(*) = 0 THEN NULL
                             ELSE count(*) FILTER (WHERE upper(severity) IN ('ERROR', 'FATAL', 'SEVERE', 'FAILURE'))::numeric / count(*) END
                    FROM silver.logs
                    WHERE event_time IS NOT NULL
                    GROUP BY date_trunc('hour', event_time), coalesce(node_id, 'UNKNOWN')
                    """
                )

                cursor.execute(
                    """
                    INSERT INTO gold.event_pattern_stats
                        (event_type, component, log_count, alert_count, error_count,
                         first_seen, last_seen)
                    SELECT
                        coalesce(event_type, 'UNKNOWN') AS event_type,
                        coalesce(component, 'UNKNOWN') AS component,
                        count(*) AS log_count,
                        count(*) FILTER (WHERE is_alert) AS alert_count,
                        count(*) FILTER (WHERE upper(severity) IN ('ERROR', 'FATAL', 'SEVERE', 'FAILURE')) AS error_count,
                        min(event_time) AS first_seen,
                        max(event_time) AS last_seen
                    FROM silver.logs
                    GROUP BY coalesce(event_type, 'UNKNOWN'), coalesce(component, 'UNKNOWN')
                    """
                )

                cursor.execute(
                    """
                    INSERT INTO gold.pipeline_run_summary
                        (batch_id, start_line, end_line, bronze_count, accepted_count,
                         rejected_count, reconciled, status, completed_at)
                    SELECT
                        b.batch_id,
                        b.start_line,
                        b.end_line,
                        b.row_count,
                        coalesce(r.accepted_count, 0),
                        coalesce(r.rejected_count, 0),
                        b.row_count = coalesce(r.accepted_count, 0) + coalesce(r.rejected_count, 0),
                        b.status,
                        b.completed_at
                    FROM ops.ingestion_batches b
                    LEFT JOIN ops.silver_batch_runs r ON r.batch_id = b.batch_id
                    WHERE b.status = 'completed'
                    """
                )

                cursor.execute("SELECT count(*) FROM silver.logs")
                silver_rows = cursor.fetchone()[0]
                cursor.execute("SELECT count(*) FROM gold.hourly_log_stats")
                hourly_rows = cursor.fetchone()[0]
                cursor.execute("SELECT count(*) FROM gold.node_hourly_stats")
                node_hourly_rows = cursor.fetchone()[0]
                cursor.execute("SELECT count(*) FROM gold.event_pattern_stats")
                event_pattern_rows = cursor.fetchone()[0]

                cursor.execute(
                    """
                    UPDATE gold.refresh_runs
                    SET status = 'completed', silver_rows = %s,
                        hourly_rows = %s, node_hourly_rows = %s,
                        event_pattern_rows = %s, completed_at = now()
                    WHERE refresh_id = %s
                    """,
                    (silver_rows, hourly_rows, node_hourly_rows, event_pattern_rows, refresh_id),
                )
            except Exception as error:
                cursor.execute(
                    """
                    UPDATE gold.refresh_runs
                    SET status = 'failed', error_detail = %s, completed_at = now()
                    WHERE refresh_id = %s
                    """,
                    (str(error), refresh_id),
                )
                raise

    return refresh_id


def reconcile(connection):
    with connection.cursor() as cursor:
        cursor.execute("SELECT count(*) FROM silver.logs")
        silver_rows = cursor.fetchone()[0]
        cursor.execute("SELECT coalesce(sum(log_count), 0) FROM gold.hourly_log_stats")
        hourly_rows = cursor.fetchone()[0]
        cursor.execute("SELECT count(*) FROM gold.pipeline_run_summary WHERE NOT reconciled")
        unreconciled_batches = cursor.fetchone()[0]
    return {
        "silver_rows": silver_rows,
        "hourly_total": hourly_rows,
        "unreconciled_batches": unreconciled_batches,
    }


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    args = argparse.ArgumentParser(description="Refresh InfraSight Gold marts from Silver")
    args.parse_args()

    with connect_database() as connection:
        apply_migration(connection)
        acquired = connection.execute("SELECT pg_try_advisory_lock(%s)", (GOLD_LOCK_KEY,)).fetchone()[0]
        if not acquired:
            raise RuntimeError("Another InfraSight Gold refresh is running")
        refresh_id = refresh_gold(connection)
        result = reconcile(connection)
        if result["hourly_total"] != result["silver_rows"]:
            raise RuntimeError(
                f"Gold reconciliation failed: Silver={result['silver_rows']}, hourly={result['hourly_total']}"
            )
        if result["unreconciled_batches"]:
            raise RuntimeError(
                f"Gold reconciliation failed: {result['unreconciled_batches']} unreconciled pipeline batches"
            )
        logger.info("Completed Gold refresh %s: %s", refresh_id, result)


if __name__ == "__main__":
    main()
