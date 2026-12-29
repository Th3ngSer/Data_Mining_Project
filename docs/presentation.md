# InfraSight — 10-Minute Presentation

## Slide 1 — Title (0:00–0:20)

**InfraSight**

End-to-End IT Infrastructure Log Analytics and Anomaly Detection Using Medallion Architecture

Subtitle: historical BGL log replay, PySpark ETL, PostgreSQL, Streamlit

## Slide 2 — Problem and objective (0:20–1:00)

- Operational teams need to find recurring alerts, event patterns, active nodes, and unusual time windows.
- The project analyzes bounded historical BGL logs.
- Scope excludes live monitoring, outage prediction, uptime, and root-cause diagnosis.
- MVP: reliable pipeline, dashboard, baseline anomaly results, tests, and report.

## Slide 3 — Dataset and classification (1:00–2:30)

- Source: BGL / Loghub / Zenodo
- Fixed historical archive: scheduled replay is appropriate.
- 4,747,963 published/measured lines
- 709 MiB extracted data
- 348,460 alert/category records among 4,713,493 accepted records
- 34,470 malformed records found in the full basic parse profile
- Source SHA-256 and MD5 recorded

Demo evidence:
- 2,000-line parser smoke sample
- 100,000-line alert/non-alert analytics sample
- 60,270-row loaded prototype population

## Slide 4 — Architecture (2:30–4:30)

```mermaid
flowchart LR
    A[BGL archive] --> B[Scheduled Bronze batches]
    B --> C[(Bronze raw logs)]
    C --> D[PySpark Silver]
    D --> E[(Silver valid logs)]
    D --> R[(Silver rejected logs)]
    E --> F[SQL Gold refresh]
    F --> G[(Gold marts)]
    G --> H[Streamlit]
    G --> I[Rolling baseline]
```

Key design points:
- Docker Compose;
- synchronous stage execution;
- source identity and line number;
- advisory lock for no overlap;
- transactionally published Bronze, Silver, and Gold results;
- dashboard Gold-only read account.

## Slide 5 — Bronze and replay protection (4:30–5:30)

- Exact raw line and source hash preserved.
- Persistent byte offset and line-number cursor.
- Deterministic batch identity.
- Bronze merge uses `(source_id, line_number)`.
- Replay does not move the cursor or duplicate rows.
- Failed stage leaves the checkpoint unchanged.

Live/demo query:

```sql
SELECT batch_id, start_line, end_line, status,
       row_count, inserted_count, replay_count
FROM ops.ingestion_batches
ORDER BY start_line;
```

## Slide 6 — Silver and reconciliation (5:30–6:30)

- Parse ten whitespace-separated logical fields.
- Preserve epoch event time.
- Normalize severity and alert status.
- Retain repeated log messages because content repetition is legitimate.
- Quarantine nine-field/invalid timestamp records.

Reconciliation rule:

`Bronze rows = accepted Silver rows + rejected rows`

Measured prototype result:
- Bronze 60,270
- Silver 60,270
- Rejected 0
- Duplicate source keys 0

## Slide 7 — Gold and anomaly baseline (6:30–7:45)

Gold marts:
- hourly log statistics;
- node-hourly statistics;
- event patterns;
- pipeline run summary;
- 5-minute anomaly features/results.

Baseline:
- global 5-minute UTC windows;
- rolling mean and population standard deviation over at most 24 hours;
- flag when log count exceeds mean + 3 standard deviations;
- 70% chronological train / 30% held-out test.

Held-out metrics:
- Precision 0.80
- Recall 0.40
- F1 0.5333

## Slide 8 — Dashboard demonstration (7:45–9:00)

Show the live dashboard:
1. Overview: 60,270 log rows, 2,324 alert rows, 3,241 error-class rows.
2. Hourly log, alert, and error trends.
3. Node and recurring event patterns.
4. Anomalies, held-out metrics, and scored windows.
5. Pipeline status: 33 batches, zero unreconciled batches.

Navigation URL: `http://localhost:8501`

## Slide 9 — Tests and challenges (9:00–9:40)

Measured validation:
- 16 tests passed.
- All three Gold totals reconcile to 60,270 Silver rows.
- Bronze/Silver replay preserved counts.
- PostgreSQL and dashboard restart preserved data.
- Gold reader could read Gold but not Silver.

Challenges:
- malformed field counts;
- transaction-safe replay;
- Docker JDK/package compatibility;
- numeric PostgreSQL types in Plotly;
- clearly separating alert labels from anomaly features.

## Slide 10 — Conclusion and Q&A (9:40–10:00)

- Working medallion pipeline.
- Real historical data and reproducible replay.
- Gold-only dashboard.
- Transparent, evaluated anomaly baseline.
- Limitations clearly documented.
- Optional future work: Isolation Forest, full-data backfill, and late-event recomputation.

Prepared references and repository walkthrough are available in the project README and report.
