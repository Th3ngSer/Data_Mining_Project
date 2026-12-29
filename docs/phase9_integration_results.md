# Phase 9 — Integration and Testing Results

## Environment

- PostgreSQL 16, Docker Compose
- PySpark 3.5.7, Python 3.11, Java 21
- Streamlit dashboard on port 8501
- Loaded local BGL population: 60,270 rows
- 33 completed Bronze and Silver batch records

## Automated test result

The complete Python unittest suite passed:

- 16 tests passed
- 0 failures

The suite includes Bronze/Silver parser tests, Gold rules, anomaly calculations, dashboard source checks, and live medallion/reconciliation checks.

## Reconciliation

| Population | Measured count |
|---|---:|
| Bronze raw rows | 60,270 |
| Silver valid logs | 60,270 |
| Silver rejected logs | 0 |
| Hourly Gold log total | 60,270 |
| Node-hourly Gold log total | 60,270 |
| Event-pattern Gold log total | 60,270 |
| Unreconciled pipeline batches | 0 |
| Duplicate Bronze source keys | 0 |
| Duplicate Silver source keys | 0 |
| Gold hourly rows | 27 |
| Anomaly feature windows | 93 |
| Anomaly result windows | 93 |

## Replay and rerun validation

- Replaying Bronze batch `9ddabc75c3998e6ae09cfc3475fbfa10` kept Bronze and Silver counts at 60,270.
- Replaying Silver batch `9ddabc75c3998e6ae09cfc3475fbfa10` kept source keys unique and counts unchanged.
- Gold rerun completed with 60,270 Silver rows, 60,270 hourly total, and zero unreconciled batches.
- Anomaly rerun regenerated 93 feature/result rows.
- Measured local rerun wall times:
  - Gold refresh: 1.80 seconds
  - Anomaly baseline: 1.73 seconds

These timings measure reruns of the loaded 60,270-row population in the local Docker environment and are not representative of full-dataset backfill throughput.

## Recovery validation

- PostgreSQL and dashboard were restarted together.
- Bronze remained 60,270 rows.
- Silver remained 60,270 rows.
- Gold hourly total remained 60,270.
- Streamlit health endpoint returned HTTP 200 after restart.

## Serving validation

- Dashboard root and health endpoints returned HTTP 200.
- Browser validation confirmed Overview, Nodes & Events, Anomalies, and Pipeline Status tabs.
- The Gold reader connected and read 27 hourly Gold rows.
- The Gold reader was denied access to `silver.logs`.

## Not yet measured

- Full 4,747,963-line ingestion throughput.
- Full-dataset late-event backfill and affected-hour recomputation.
- Complete scheduled ingestion of every source batch.
- Isolation Forest upgrade is optional and not included in measured metrics.

## Interpretation limits

This is a 60,270-row local prototype population, not the complete 4.75-million-line archive. Results demonstrate pipeline integration and replay behavior; they do not claim live telemetry, uptime measurement, outage forecasting, or root-cause diagnosis.
