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

CREATE INDEX IF NOT EXISTS gold_node_hourly_lookup_idx
    ON gold.node_hourly_stats (node_id, hour_start);
CREATE INDEX IF NOT EXISTS gold_event_pattern_count_idx
    ON gold.event_pattern_stats (log_count DESC);
CREATE INDEX IF NOT EXISTS gold_pipeline_summary_completed_idx
    ON gold.pipeline_run_summary (completed_at DESC);

DO $block$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'infrasight_gold_reader') THEN
        GRANT USAGE ON SCHEMA gold TO infrasight_gold_reader;
        GRANT SELECT ON ALL TABLES IN SCHEMA gold TO infrasight_gold_reader;
    END IF;
END
$block$;
