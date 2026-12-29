CREATE TABLE IF NOT EXISTS gold.ml_features (
    window_start timestamptz NOT NULL,
    window_minutes integer NOT NULL CHECK (window_minutes > 0),
    log_count bigint NOT NULL CHECK (log_count >= 0),
    distinct_event_patterns bigint NOT NULL CHECK (distinct_event_patterns >= 0),
    repeated_message_frequency numeric NOT NULL,
    alert_count bigint NOT NULL CHECK (alert_count >= 0),
    alert_window boolean NOT NULL,
    feature_version text NOT NULL,
    refreshed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (window_start, window_minutes, feature_version)
);

CREATE TABLE IF NOT EXISTS gold.anomaly_results (
    window_start timestamptz NOT NULL,
    window_minutes integer NOT NULL,
    model_version text NOT NULL,
    log_count bigint NOT NULL,
    baseline_mean numeric NOT NULL,
    baseline_stddev numeric NOT NULL,
    threshold numeric NOT NULL,
    z_score numeric NOT NULL,
    is_anomaly boolean NOT NULL,
    alert_truth boolean NOT NULL,
    train_window boolean NOT NULL,
    scored_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (window_start, window_minutes, model_version)
);

CREATE TABLE IF NOT EXISTS gold.anomaly_evaluation (
    model_version text PRIMARY KEY,
    split_name text NOT NULL,
    total_windows integer NOT NULL,
    positive_windows integer NOT NULL,
    predicted_windows integer NOT NULL,
    true_positives integer NOT NULL,
    false_positives integer NOT NULL,
    false_negatives integer NOT NULL,
    precision numeric,
    recall numeric,
    f1 numeric,
    evaluated_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS gold_ml_features_window_idx
    ON gold.ml_features (window_start, window_minutes);
CREATE INDEX IF NOT EXISTS gold_anomaly_results_window_idx
    ON gold.anomaly_results (window_start, window_minutes);

DO $block$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'infrasight_gold_reader') THEN
        GRANT USAGE ON SCHEMA gold TO infrasight_gold_reader;
        GRANT SELECT ON ALL TABLES IN SCHEMA gold TO infrasight_gold_reader;
    END IF;
END
$block$;
