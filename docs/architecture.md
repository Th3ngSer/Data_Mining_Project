# InfraSight Architecture and Requirements

## Use cases

1. Display total, alert, and agreed severity counts over UTC time.
2. Compare log activity and alert frequency across nodes and components.
3. Identify repeated event patterns and unusual time windows.
4. Show pipeline batch freshness and Bronze-to-Silver reconciliation.
5. Present a transparent anomaly baseline, with optional held-out model results kept separate.

## Source classification

- Source: fixed historical BGL archive.
- Strategy: sequential scheduled replay through a source-line-range manifest.
- Schedule: demo delay is configurable; only one batch may run at a time.
- Event time: BGL epoch field; stored as UTC timestamp.
- Ingestion time: current container time.
- Scope: no live collection or outage prediction.

## Four-stage architecture

```mermaid
flowchart TD
    A[BGL archive] --> B[Scheduled batch manifest]
    B --> C[PySpark ingestion]
    C --> D[(PostgreSQL bronze)]
    D --> E[PySpark validation]
    E --> F[(PostgreSQL silver)]
    E --> R[(silver rejected_logs)]
    F --> G[PySpark aggregates and scoring]
    G --> H[(PostgreSQL gold)]
    H --> I[Streamlit reads Gold only]
```

A batch is not complete until Bronze → Silver → Gold publication succeeds. Gold is published transactionally. The dashboard uses a read-only account that has no Bronze or Silver privileges.

Bronze ingestion reads an immutable source using a persistent byte-offset and line-number cursor. PySpark writes each bounded batch into an isolated PostgreSQL staging table; a database transaction merges the staged rows, completes the batch record, and advances the cursor together. A PostgreSQL advisory lock enforces a single scheduler. The natural key `(source_id, line_number)` makes retried and explicit batch replays idempotent.

## Metric dictionary

| Metric | Definition | Population |
|---|---|---|
| log_count | Count of accepted valid log rows | Silver accepted rows |
| alert_count | Count where `is_alert = true` | Label is not `-` |
| error_count | Count with mapped severity `ERROR`, `FATAL`, `SEVERE`, or `FAILURE` | Severity mapping, separately from alert status |
| alert_rate | `alert_count / log_count` | Accepted parsed rows; return null or 0.0 with explicit no-denominator handling |
| error_rate | `error_count / log_count` | Accepted parsed rows |
| accepted_count | Valid rows successfully transformed | Silver |
| rejected_count | Rows quarantined for parse or validation failure | Silver rejected_logs |

## Data contracts

### Bronze `bronze.raw_logs`

- `source_id`: stable archive identifier.
- `source_sha256`: immutable source-file hash.
- `line_number`: original 1-based line number.
- `raw_line`: exact source text excluding line terminators.
- `batch_id`: manifest batch identifier.
- `ingested_at`: ingestion timestamp.
- Unique key: `(source_id, line_number)`.

### Silver `silver.logs`

- `source_id`, `line_number`, `batch_id`
- `event_time` as UTC timestamp
- `node_id`, `component`, `severity`, `event_type`, `message`
- `is_alert`, `alert_category`
- Stable source key is `(source_id, line_number)`.

### Silver quarantine `silver.rejected_logs`

- Source key fields and batch ID
- `reason_code`, `reason_detail`, `raw_line`, `rejected_at`

### Gold baseline marts

- `hourly_log_stats`: UTC hour, log_count, alert_count, error_count
- `node_hourly_stats`: UTC hour and node, total and severity/alert counts
- `event_pattern_stats`: event type/component reporting period counts
- `pipeline_run_summary`: batch, accepted, rejected, status, timing, freshness

## Acceptance tests

- End-to-end smoke batch creates Bronze, Silver, and Gold rows.
- Replaying the same source range leaves Bronze counts unchanged.
- Bronze accepted plus rejected reconciles to Bronze source rows for a completed batch.
- Gold totals reconcile with Silver for the same UTC window.
- Late/out-of-order event-time records update the correct window.
- A read-only dashboard role cannot access Bronze or Silver.
- At least two scheduled or explicitly triggered runs execute sequentially with no overlap.

## Phase 2–3 validation

The local infrastructure is verified with:

- PostgreSQL 16 on host port `5433` and container port `5432`.
- PySpark 3.5.7 with Java 21 and PostgreSQL JDBC 42.7.3.
- Bronze, Silver, Gold, and ops schemas initialized automatically.
- A read-only Gold role that can connect but cannot access Bronze.
- Persistent PostgreSQL volume data surviving container restart.
- Successful Spark write and JDBC read-back of `ops.infrastructure_smoke`.

## Phase 4 ingestion operations

- The `ingestion` Compose service defaults to 10,000 source lines per batch, on a 120-second UTC-independent interval.
- `ops.ingestion_sources` stores content hash and next line/byte offset; `ops.ingestion_batches` stores deterministic range IDs and replay counts.
- `bronze.raw_logs` preserves each source line and uses `(source_id, line_number)` as its primary key.
- A failed load cannot advance the cursor: staging is replaced on retry, while Bronze merge, batch completion, and cursor update share one transaction.
- `--once` processes at most one new batch; `--replay-batch` reloads an already completed range without moving the cursor.
- The source hash is checked on startup; changed content requires a new source ID.

## Phase 5 validation

- PySpark 3.5.7 parses completed Bronze batches before publication.
- The 2,000-line smoke parser test and 100,000-line data sample informed field-count and alert/non-alert test coverage.
- Valid rows are stored in `silver.logs`; malformed field counts and invalid epochs are quarantined in `silver.rejected_logs`.
- Legitimate repeated messages remain separate rows; replay idempotency uses `(source_id, line_number)`.
- Phase 5 validation currently reconciles 60,270 Bronze rows with 60,270 Silver rows and 0 rejected rows in the loaded local batches.
- Replaying the first Silver batch preserves row counts and increments `ops.silver_batch_runs.replay_count`.

## Phase 6 validation

- Gold is rebuilt transactionally from Silver, in UTC hourly windows and node/hour combinations.
- `gold.hourly_log_stats` reconciles to 60,270 Silver rows in the current local dataset.
- `gold.node_hourly_stats` and `gold.event_pattern_stats` reconcile to the same 60,270 Silver population.
- All 33 completed pipeline batches reconcile Bronze = accepted Silver + rejected Silver.
- Re-running the Gold refresh produced stable totals and a second completed refresh run.
- The Gold reader role can read Gold marts but is denied Silver access.

## Phase 7 validation

- Features use global 5-minute UTC windows, with log count, distinct event patterns, repeated-message frequency, and alert-window truth.
- The anomaly model is a rolling population z-score baseline using at most the prior 24 hours and threshold `mean + 3 * stddev`.
- Training uses the first 70 percent of chronological windows; metrics use the final 30 percent.
- BGL alert labels are truth only and are not model features.
- The loaded 60,270 Silver rows produced 93 feature windows, 14 alert windows, and 7 flagged windows.
- Held-out metrics: precision 0.80, recall 0.40, F1 0.5333.
- Rerunning the baseline recreated 93 features and 93 results with identical metrics.

## Phase 8 validation

- Streamlit dashboard is served on port 8501 and responds with HTTP 200.
- Overview metrics are populated from Gold: 60,270 log rows, 2,324 alert rows, 3,241 error-class rows.
- The anomaly tab renders the rolling z-score plot and held-out metrics.
- The pipeline tab reports 33 completed batches, 60,270 source lines, and zero unreconciled batches.
- Browser validation confirmed Overview, Nodes & Events, Anomalies, and Pipeline Status tabs load without the previous anomaly plotting error.
- The dashboard account is read-only and has no Silver or Bronze access.

## Scope boundaries

This project measures historical log trends and anomalies. It does not infer uptime, CPU, memory, root causes, or future outages. All anomaly output must show model/baseline version and coverage.
