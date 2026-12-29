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
