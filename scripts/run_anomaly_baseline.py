import argparse
import logging
import math
import os

import psycopg

logger = logging.getLogger("infrasight.anomaly")
MODEL_VERSION = "rolling-zscore-v1"
FEATURE_VERSION = "global-window-v1"
WINDOW_MINUTES = 5
BASELINE_WINDOWS = 24 * 12
Z_THRESHOLD = 3.0
SILVER_LOCK_KEY = 1196573007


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
    migration_path = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "sql", "migrations", "005_anomaly_baseline.sql"))
    sql = open(migration_path, encoding="utf-8")
    with connection.transaction():
        with connection.cursor() as cursor:
            cursor.execute(sql.read())


def build_features(connection):
    interval = f"{WINDOW_MINUTES} minutes"
    with connection.transaction():
        with connection.cursor() as cursor:
            cursor.execute("TRUNCATE TABLE gold.ml_features")
            cursor.execute("TRUNCATE TABLE gold.anomaly_results")
            cursor.execute("TRUNCATE TABLE gold.anomaly_evaluation")
            cursor.execute(
                f"""
                INSERT INTO gold.ml_features
                    (window_start, window_minutes, log_count,
                     distinct_event_patterns, repeated_message_frequency,
                     alert_count, alert_window, feature_version)
                WITH windows AS (
                    SELECT
                        to_timestamp(floor(extract(epoch FROM event_time) / ({WINDOW_MINUTES * 60})) * ({WINDOW_MINUTES * 60}))
                            AS window_start,
                        count(*) AS log_count,
                        count(DISTINCT coalesce(event_type, 'UNKNOWN') || '|' || coalesce(component, 'UNKNOWN')) AS distinct_event_patterns,
                        count(*) FILTER (WHERE message IS NOT NULL) AS message_count,
                        count(*) FILTER (WHERE is_alert) AS alert_count
                    FROM silver.logs
                    WHERE event_time IS NOT NULL
                    GROUP BY 1
                ),
                repeated AS (
                    SELECT
                        to_timestamp(floor(extract(epoch FROM event_time) / ({WINDOW_MINUTES * 60})) * ({WINDOW_MINUTES * 60})) AS window_start,
                        count(*) - count(DISTINCT message) AS repeated_message_count,
                        count(*) AS total_message_count
                    FROM silver.logs
                    WHERE event_time IS NOT NULL
                    GROUP BY 1
                )
                SELECT
                    w.window_start,
                    %s,
                    w.log_count,
                    w.distinct_event_patterns,
                    CASE WHEN r.total_message_count = 0 THEN 0
                         ELSE (r.repeated_message_count::numeric / r.total_message_count) END,
                    w.alert_count,
                    w.alert_count > 0,
                    %s
                FROM windows w
                JOIN repeated r USING (window_start)
                """,
                (WINDOW_MINUTES, FEATURE_VERSION),
            )


def mean(values):
    return sum(values) / len(values) if values else 0.0


def population_stddev(values):
    if len(values) < 2:
        return 0.0
    avg = mean(values)
    return math.sqrt(sum((value - avg) ** 2 for value in values) / len(values))


def decimal_number(value):
    return float(value or 0)


def score_baseline(connection):
    with connection.transaction():
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT window_start, log_count, alert_window
                FROM gold.ml_features
                WHERE window_minutes = %s AND feature_version = %s
                ORDER BY window_start
                """,
                (WINDOW_MINUTES, FEATURE_VERSION),
            )
            rows = cursor.fetchall()

            if len(rows) < 2:
                raise RuntimeError("At least two chronological feature windows are required")

            split_index = max(1, int(len(rows) * 0.70))
            results = []
            for index, (window_start, log_count, alert_truth) in enumerate(rows):
                history = [int(row[1]) for row in rows[max(0, index - BASELINE_WINDOWS):index]]
                baseline_mean = mean(history)
                baseline_stddev = population_stddev(history)
                threshold = baseline_mean + Z_THRESHOLD * baseline_stddev
                z_score = 0.0 if baseline_stddev == 0 else (int(log_count) - baseline_mean) / baseline_stddev
                is_anomaly = index >= 1 and int(log_count) > threshold
                train_window = index < split_index
                results.append(
                    (
                        window_start,
                        WINDOW_MINUTES,
                        MODEL_VERSION,
                        int(log_count),
                        baseline_mean,
                        baseline_stddev,
                        threshold,
                        z_score,
                        is_anomaly,
                        bool(alert_truth),
                        train_window,
                    )
                )

            cursor.executemany(
                """
                INSERT INTO gold.anomaly_results
                    (window_start, window_minutes, model_version, log_count,
                     baseline_mean, baseline_stddev, threshold, z_score,
                     is_anomaly, alert_truth, train_window)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                results,
            )

            test_results = [row for row in results if not row[10]]
            tp = sum(1 for row in test_results if row[8] and row[9])
            fp = sum(1 for row in test_results if row[8] and not row[9])
            fn = sum(1 for row in test_results if not row[8] and row[9])
            predicted = tp + fp
            positives = sum(1 for row in test_results if row[9])
            precision = tp / predicted if predicted else 0.0
            recall = tp / positives if positives else 0.0
            f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0

            cursor.execute(
                """
                INSERT INTO gold.anomaly_evaluation
                    (model_version, split_name, total_windows, positive_windows,
                     predicted_windows, true_positives, false_positives, false_negatives,
                     precision, recall, f1)
                VALUES (%s, 'chronological-held-out', %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (model_version) DO UPDATE
                SET split_name = EXCLUDED.split_name,
                    total_windows = EXCLUDED.total_windows,
                    positive_windows = EXCLUDED.positive_windows,
                    predicted_windows = EXCLUDED.predicted_windows,
                    true_positives = EXCLUDED.true_positives,
                    false_positives = EXCLUDED.false_positives,
                    false_negatives = EXCLUDED.false_negatives,
                    precision = EXCLUDED.precision,
                    recall = EXCLUDED.recall,
                    f1 = EXCLUDED.f1,
                    evaluated_at = now()
                """,
                (MODEL_VERSION, len(test_results), positives, predicted, tp, fp, fn, precision, recall, f1),
            )

    return len(rows), len(test_results)


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    args = argparse.ArgumentParser(description="Build Gold anomaly features and rolling baseline")
    args.parse_args()

    with connect_database() as connection:
        apply_migration(connection)
        acquired = connection.execute("SELECT pg_try_advisory_lock(%s)", (SILVER_LOCK_KEY,)).fetchone()[0]
        if not acquired:
            raise RuntimeError("Another InfraSight anomaly run is active")
        build_features(connection)
        total_windows, test_windows = score_baseline(connection)
        logger.info("Completed anomaly baseline: total_windows=%s held_out_windows=%s", total_windows, test_windows)


if __name__ == "__main__":
    main()
