# InfraSight — Final Project Report

**Project:** End-to-End IT Infrastructure Log Analytics and Anomaly Detection Platform Using Medallion Architecture

**Course:** Data Mining Final Assignment & Group Project

## 1. Introduction

InfraSight is a reproducible local analytics platform for historical infrastructure log data. It uses a medallion architecture—Bronze for preserved raw text, Silver for typed and validated records, and Gold for analytical marts—to support operational trends and anomaly screening.

The project does not monitor live systems or claim uptime, CPU/RAM measurement, root-cause diagnosis, or outage forecasting. It demonstrates bounded replay of a fixed historical dataset and serves validated analytical results to a Streamlit dashboard.

## 2. Problem and objectives

System engineers benefit from understanding recurring alerts, event patterns, node activity, and unusual time windows. InfraSight was designed to:

1. classify and profile the BGL source;
2. ingest bounded historical micro-batches sequentially;
3. preserve raw source records and replay safely;
4. quarantine malformed records instead of silently losing them;
5. publish reconciled analytical Gold tables;
6. present hourly, node, event-pattern, pipeline, and anomaly information;
7. evaluate a transparent anomaly baseline on chronological held-out data.

## 3. Data source and classification

The source is the BGL log dataset distributed through Loghub and hosted on Zenodo:

- Loghub repository: https://github.com/logpai/loghub/tree/master/BGL
- Zenodo release: https://zenodo.org/records/8196385
- ZIP MD5: `4452953c470f2d95fcb32d5f6e733f7a`
- Extracted BGL SHA-256: `666130b15ef44eb32fd02bd053e6c6e007c37696b5e7e8b9d8e45b729876a5d2`

The archive is fixed and bounded, so scheduled replay is appropriate. Live collection, Kafka streaming, Kubernetes, and cloud hosting were excluded as MVP scope.

### Published and measured data size

The archive listing describes 4,747,963 lines and about 708.76 MiB raw data. Local extraction measured 4,747,963 lines and 709 MiB. The published and measured line counts match.

### Streaming profile findings

- Accepted ten-field records: 4,713,493
- Rejected or malformed nine-field records: 34,470
- Non-alert rows: 4,365,033
- Alert/category rows: 348,460
- Alert rate among accepted rows: 7.3928%
- Distinct nodes: 69,252
- Earliest epoch converted to UTC: 2005-06-03 22:42:50 UTC
- Latest epoch converted to UTC: 2006-01-04 16:00:05 UTC
- File-order out-of-order epoch steps: 0

The first 2,000-line sample contains only non-alert records and is used for parser smoke testing. A representative chronological 100,000-line sample contains 97,391 non-alert and 2,609 alert/category rows.

## 4. System architecture

InfraSight uses Docker Compose with PostgreSQL and local-mode PySpark containers. The processing stages are:

```mermaid
flowchart TD
    A[BGL historical archive] --> B[Sequential batch manifest]
    B --> C[PySpark Bronze ingestion]
    C --> D[(PostgreSQL bronze.raw_logs)]
    D --> E[PySpark Silver transformation]
    E --> F[(PostgreSQL silver.logs)]
    E --> R[(PostgreSQL silver.rejected_logs)]
    F --> G[SQL Gold refresh]
    G --> H[(PostgreSQL Gold marts)]
    H --> I[Rolling z-score baseline]
    I --> J[(Gold anomaly tables)]
    J --> K[Streamlit dashboard]
    H --> K
```

PostgreSQL advisory locks prevent overlapping ingestion or Gold refresh processes. The dashboard uses a dedicated read-only account for the Gold schema.

## 5. Data model and transformations

### Bronze

`bronze.raw_logs` preserves:

- stable source ID;
- source SHA-256;
- original one-based line number;
- exact raw text;
- batch ID;
- ingestion timestamp.

The primary key is `(source_id, line_number)`. Replayed source ranges therefore cannot create duplicate rows.

### Silver

`silver.logs` contains:

- source and line identity;
- batch ID;
- parsed UTC event time;
- node, component, severity, event type, and message;
- `is_alert` and alert category.

`silver.rejected_logs` stores source identity, raw text, reason code, reason detail, and rejection timestamp. In the loaded prototype population, no rejected rows were present because the loaded early batches contained valid ten-field records.

### Gold

Gold tables include:

- `gold.hourly_log_stats`;
- `gold.node_hourly_stats`;
- `gold.event_pattern_stats`;
- `gold.pipeline_run_summary`;
- `gold.refresh_runs`;
- `gold.ml_features`;
- `gold.anomaly_results`;
- `gold.anomaly_evaluation`.

Metric definitions distinguish:

- alert count: BGL label is not `-`;
- error count: severity in `ERROR`, `FATAL`, `SEVERE`, or `FAILURE`;
- alert and error rates: counts divided by accepted log count;
- anomaly truth: explicit BGL alert-window label, not a feature.

## 6. Implementation and replay protection

Each Bronze batch reads a fixed source range using a persistent byte offset and line number. It stages bounded data, validates the staged range, merges by source-line key, completes batch metadata, and advances the source cursor. The database transaction prevents partial cursor and batch publication.

The replay runner reloads completed ranges and increments replay metadata without changing the source cursor or creating duplicate source keys.

The scheduler service uses one batch at a time and skips overlapping runs through an advisory lock. The demo can use a short interval and small batch size, while production-sized replay can use 10,000 lines and 120 seconds.

## 7. Anomaly baseline

The model creates global 5-minute UTC windows and calculates:

- log count;
- distinct event-pattern count;
- repeated-message frequency;
- whether a window contains a BGL alert.

The transparent baseline computes a rolling historical mean and population standard deviation over up to the preceding 24 hours. It flags a window when:

`log_count > mean + 3 * standard_deviation`

Chronological data was split 70% for training and 30% for held-out evaluation. BGL labels were kept outside the feature set and used only to define alert-window truth.

### Measured held-out results

- Total held-out windows: 28
- Positive alert windows: 10
- Predicted anomaly windows: 5
- True positives: 4
- False positives: 1
- False negatives: 6
- Precision: 0.80
- Recall: 0.40
- F1: 0.5333

These results describe the selected historical subset and baseline. They do not establish outage prediction accuracy.

## 8. Dashboard

Streamlit serves the following views:

1. Overview: log, alert, and error totals with hourly trends and rates.
2. Nodes & Events: node filtering and recurring event-pattern analysis.
3. Anomalies: scored windows, held-out metrics, confusion counts, and model limitations.
4. Pipeline Status: completed batches, source-line coverage, reconciliation, and refresh history.

The dashboard uses only Gold queries. The read-only account is denied access to Bronze and Silver.

## 9. Testing and measured validation

The complete unittest suite contained 16 tests and passed with zero failures. End-to-end reconciliation found:

- Bronze rows: 60,270
- Silver valid rows: 60,270
- Rejected rows: 0
- Hourly, node-hourly, and event-pattern totals: 60,270
- Unreconciled pipeline batches: 0
- Duplicate Bronze source keys: 0
- Duplicate Silver source keys: 0
- Anomaly features: 93
- Anomaly results: 93
- Gold hourly rows: 27

Gold and anomaly reruns preserved stable totals. PostgreSQL and dashboard restart left Bronze, Silver, and Gold populations unchanged. The dashboard health endpoint returned HTTP 200.

Measured rerun wall times for the local 60,270-row population were 1.80 seconds for Gold refresh and 1.73 seconds for anomaly scoring. These are not full-dataset throughput benchmarks.

## 10. Limitations

- The full 4.747-million-line dataset has not been used for a complete scale benchmark.
- The anomaly model is a transparent baseline, not a deployed outage predictor.
- BGL alert labels are a historical label definition, not proof of real incidents.
- Malformed nine-field lines are quarantined and are not silently normalized.
- Epoch values are used as event time; textual date/time fields are not assumed to represent an undocumented timezone.
- A 60,270-row prototype dataset is not representative of the complete source distribution.

## 11. Deliverables and submission gate

Completed:

- Dataset identified and profiled.
- Docker/PostgreSQL/PySpark infrastructure implemented.
- Scheduled Bronze ingestion and replay protection demonstrated.
- Silver parsing and quarantine implemented.
- Gold marts and reconciliation implemented.
- Rolling anomaly baseline and chronological evaluation implemented.
- Gold-only Streamlit dashboard implemented.
- Automated tests and integration results recorded.
- Source attribution and limitations documented.

## 12. References

- Loghub repository and BGL documentation: https://github.com/logpai/loghub/tree/master/BGL
- Zenodo BGL release: https://zenodo.org/records/8196385
- Apache PySpark documentation
- PostgreSQL 16 documentation
- Streamlit documentation
- Oliner and Stearley, “What Supercomputers Say: A Study of Five System Logs,” DSN, 2007
- Zhu et al., “Loghub: A Large Collection of System Log Datasets for AI-driven Log Analytics,” ISSRE, 2023
