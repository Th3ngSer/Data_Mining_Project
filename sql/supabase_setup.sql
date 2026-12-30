CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS ops;

CREATE TABLE IF NOT EXISTS ops.infrastructure_smoke (
    id integer PRIMARY KEY,
    service text NOT NULL,
    checked_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS ops.ingestion_sources (
    source_id text PRIMARY KEY,
    source_sha256 char(64) NOT NULL,
    source_path text NOT NULL,
    next_line bigint NOT NULL DEFAULT 1 CHECK (next_line >= 1),
    byte_offset bigint NOT NULL DEFAULT 0 CHECK (byte_offset >= 0),
    eof boolean NOT NULL DEFAULT false,
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS ops.ingestion_batches (
    batch_id text PRIMARY KEY,
    source_id text NOT NULL REFERENCES ops.ingestion_sources(source_id),
    start_line bigint NOT NULL CHECK (start_line >= 1),
    end_line bigint NOT NULL CHECK (end_line >= start_line),
    start_offset bigint NOT NULL CHECK (start_offset >= 0),
    end_offset bigint NOT NULL CHECK (end_offset >= start_offset),
    status text NOT NULL CHECK (status IN ('running', 'completed')),
    row_count integer NOT NULL CHECK (row_count >= 0),
    inserted_count integer NOT NULL DEFAULT 0 CHECK (inserted_count >= 0),
    started_at timestamptz NOT NULL DEFAULT now(),
    completed_at timestamptz,
    replay_count integer NOT NULL DEFAULT 0 CHECK (replay_count >= 0),
    last_replayed_at timestamptz,
    UNIQUE (source_id, start_line, end_line)
);

CREATE TABLE IF NOT EXISTS bronze.raw_logs (
    source_id text NOT NULL REFERENCES ops.ingestion_sources(source_id),
    source_sha256 char(64) NOT NULL,
    line_number bigint NOT NULL CHECK (line_number >= 1),
    raw_line text NOT NULL,
    batch_id text NOT NULL REFERENCES ops.ingestion_batches(batch_id),
    ingested_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (source_id, line_number)
);

CREATE TABLE IF NOT EXISTS bronze.raw_logs_stage (
    source_id text NOT NULL,
    source_sha256 char(64) NOT NULL,
    line_number bigint NOT NULL,
    raw_line text NOT NULL,
    batch_id text NOT NULL,
    ingested_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS ingestion_batches_source_status_idx
    ON ops.ingestion_batches (source_id, status);

CREATE TABLE IF NOT EXISTS silver.logs (
    source_id text NOT NULL,
    line_number bigint NOT NULL,
    batch_id text NOT NULL,
    event_time timestamptz,
    node_id text,
    component text,
    severity text,
    event_type text,
    message text,
    is_alert boolean NOT NULL,
    alert_category text,
    transformed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (source_id, line_number)
);

CREATE TABLE IF NOT EXISTS silver.rejected_logs (
    source_id text NOT NULL,
    line_number bigint NOT NULL,
    batch_id text NOT NULL,
    raw_line text NOT NULL,
    reason_code text NOT NULL,
    reason_detail text NOT NULL,
    rejected_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (source_id, line_number)
);

CREATE TABLE IF NOT EXISTS silver.logs_stage (
    source_id text NOT NULL,
    line_number bigint NOT NULL,
    batch_id text NOT NULL,
    event_time timestamptz,
    node_id text,
    component text,
    severity text,
    event_type text,
    message text,
    is_alert boolean NOT NULL,
    alert_category text,
    transformed_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS silver.rejected_logs_stage (
    source_id text NOT NULL,
    line_number bigint NOT NULL,
    batch_id text NOT NULL,
    raw_line text NOT NULL,
    reason_code text NOT NULL,
    reason_detail text NOT NULL,
    rejected_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS ops.silver_batch_runs (
    batch_id text PRIMARY KEY,
    accepted_count integer NOT NULL CHECK (accepted_count >= 0),
    rejected_count integer NOT NULL CHECK (rejected_count >= 0),
    status text NOT NULL CHECK (status IN ('running', 'completed')),
    started_at timestamptz NOT NULL DEFAULT now(),
    completed_at timestamptz,
    replay_count integer NOT NULL DEFAULT 0 CHECK (replay_count >= 0)
);

CREATE TABLE IF NOT EXISTS gold.hourly_log_stats (
    hour_start timestamptz PRIMARY KEY,
    log_count bigint NOT NULL CHECK (log_count >= 0),
    alert_count bigint NOT NULL CHECK (alert_count >= 0),
    error_count bigint NOT NULL CHECK (error_count >= 0),
    alert_rate numeric,
    error_rate numeric,
    refreshed_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS gold.node_hourly_stats (
    hour_start timestamptz NOT NULL,
    node_id text NOT NULL,
    log_count bigint NOT NULL CHECK (log_count >= 0),
    alert_count bigint NOT NULL CHECK (alert_count >= 0),
    error_count bigint NOT NULL CHECK (error_count >= 0),
    alert_rate numeric,
    error_rate numeric,
    refreshed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (hour_start, node_id)
);

CREATE TABLE IF NOT EXISTS gold.event_pattern_stats (
    event_type text NOT NULL,
    component text NOT NULL,
    log_count bigint NOT NULL CHECK (log_count >= 0),
    alert_count bigint NOT NULL CHECK (alert_count >= 0),
    error_count bigint NOT NULL CHECK (error_count >= 0),
    first_seen timestamptz,
    last_seen timestamptz,
    refreshed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (event_type, component)
);

CREATE TABLE IF NOT EXISTS gold.pipeline_run_summary (
    batch_id text PRIMARY KEY,
    start_line bigint NOT NULL,
    end_line bigint NOT NULL,
    bronze_count integer NOT NULL CHECK (bronze_count >= 0),
    accepted_count integer NOT NULL CHECK (accepted_count >= 0),
    rejected_count integer NOT NULL CHECK (rejected_count >= 0),
    reconciled boolean NOT NULL,
    status text NOT NULL,
    completed_at timestamptz,
    refreshed_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS gold.refresh_runs (
    refresh_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    status text NOT NULL CHECK (status IN ('running', 'completed', 'failed')),
    silver_rows bigint NOT NULL DEFAULT 0,
    hourly_rows bigint NOT NULL DEFAULT 0,
    node_hourly_rows bigint NOT NULL DEFAULT 0,
    event_pattern_rows bigint NOT NULL DEFAULT 0,
    started_at timestamptz NOT NULL DEFAULT now(),
    completed_at timestamptz,
    error_detail text
);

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

CREATE INDEX IF NOT EXISTS silver_logs_event_time_idx ON silver.logs (event_time);
CREATE INDEX IF NOT EXISTS silver_logs_node_event_idx ON silver.logs (node_id, event_time);
CREATE INDEX IF NOT EXISTS silver_rejected_batch_idx ON silver.rejected_logs (batch_id);
CREATE INDEX IF NOT EXISTS gold_node_hourly_lookup_idx ON gold.node_hourly_stats (node_id, hour_start);
CREATE INDEX IF NOT EXISTS gold_event_pattern_count_idx ON gold.event_pattern_stats (log_count DESC);
CREATE INDEX IF NOT EXISTS gold_pipeline_summary_completed_idx ON gold.pipeline_run_summary (completed_at DESC);
CREATE INDEX IF NOT EXISTS gold_ml_features_window_idx ON gold.ml_features (window_start, window_minutes);
CREATE INDEX IF NOT EXISTS gold_anomaly_results_window_idx ON gold.anomaly_results (window_start, window_minutes);
