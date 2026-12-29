import os

import psycopg


def connect(user=None, password=None):
    return psycopg.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        dbname=os.getenv("POSTGRES_DB", "infrasight"),
        user=user or os.getenv("POSTGRES_USER", "infrasight"),
        password=password or os.getenv("POSTGRES_PASSWORD", "change-me-for-local-development"),
        autocommit=True,
    )


def scalar(connection, sql, params=()):
    with connection.cursor() as cursor:
        cursor.execute(sql, params)
        return cursor.fetchone()[0]


def run_checks():
    failures = []
    with connect() as connection:
        bronze = scalar(connection, "SELECT count(*) FROM bronze.raw_logs")
        silver = scalar(connection, "SELECT count(*) FROM silver.logs")
        rejected = scalar(connection, "SELECT count(*) FROM silver.rejected_logs")
        hourly = scalar(connection, "SELECT coalesce(sum(log_count), 0) FROM gold.hourly_log_stats")
        node_hourly = scalar(connection, "SELECT coalesce(sum(log_count), 0) FROM gold.node_hourly_stats")
        event_patterns = scalar(connection, "SELECT coalesce(sum(log_count), 0) FROM gold.event_pattern_stats")
        unreconciled = scalar(connection, "SELECT count(*) FROM gold.pipeline_run_summary WHERE NOT reconciled")
        duplicate_silver = scalar(connection,
            "SELECT count(*) FROM (SELECT source_id,line_number FROM silver.logs GROUP BY source_id,line_number HAVING count(*)>1) d")
        duplicate_bronze = scalar(connection,
            "SELECT count(*) FROM (SELECT source_id,line_number FROM bronze.raw_logs GROUP BY source_id,line_number HAVING count(*)>1) d")
        anomaly_features = scalar(connection, "SELECT count(*) FROM gold.ml_features")
        anomaly_results = scalar(connection, "SELECT count(*) FROM gold.anomaly_results")

        if silver != bronze - rejected:
            failures.append(f"Silver reconciliation: bronze={bronze}, silver={silver}, rejected={rejected}")
        if hourly != silver:
            failures.append(f"Hourly reconciliation: silver={silver}, hourly={hourly}")
        if node_hourly != silver:
            failures.append(f"Node-hour reconciliation: silver={silver}, node_hourly={node_hourly}")
        if event_patterns != silver:
            failures.append(f"Event-pattern reconciliation: silver={silver}, event_patterns={event_patterns}")
        if unreconciled:
            failures.append(f"Pipeline has {unreconciled} unreconciled batches")
        if duplicate_silver:
            failures.append(f"Silver has {duplicate_silver} duplicate source keys")
        if duplicate_bronze:
            failures.append(f"Bronze has {duplicate_bronze} duplicate source keys")

    try:
        with connect("infrasight_gold_reader", os.getenv("GOLD_READ_PASSWORD", "change-me-gold-reader")) as reader:
            gold_count = scalar(reader, "SELECT count(*) FROM gold.hourly_log_stats")
            try:
                scalar(reader, "SELECT count(*) FROM silver.logs")
                failures.append("Gold reader unexpectedly accessed Silver")
            except psycopg.Error:
                pass
    except psycopg.Error as error:
        failures.append(f"Gold reader connection failed: {error}")
        gold_count = 0

    results = {
        "bronze": bronze,
        "silver": silver,
        "rejected": rejected,
        "hourly": hourly,
        "node_hourly": node_hourly,
        "event_patterns": event_patterns,
        "unreconciled_batches": unreconciled,
        "duplicate_bronze": duplicate_bronze,
        "duplicate_silver": duplicate_silver,
        "anomaly_features": anomaly_features,
        "anomaly_results": anomaly_results,
        "gold_reader_hour_rows": gold_count,
    }
    return results, failures


if __name__ == "__main__":
    measured, failures = run_checks()
    for key, value in measured.items():
        print(f"{key}={value}")
    if failures:
        print("FAIL")
        for failure in failures:
            print(f"- {failure}")
        raise SystemExit(1)
    print("PASS")
