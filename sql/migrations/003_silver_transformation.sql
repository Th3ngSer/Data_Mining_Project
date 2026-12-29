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

CREATE INDEX IF NOT EXISTS silver_logs_event_time_idx ON silver.logs (event_time);
CREATE INDEX IF NOT EXISTS silver_logs_node_event_idx ON silver.logs (node_id, event_time);
CREATE INDEX IF NOT EXISTS silver_rejected_batch_idx ON silver.rejected_logs (batch_id);
