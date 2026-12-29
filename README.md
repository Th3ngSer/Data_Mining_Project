# InfraSight

InfraSight is an end-to-end infrastructure log analytics prototype based on the BGL Loghub dataset. The implementation follows Bronze/Silver/Gold medallion architecture and serves Gold data through a later Streamlit dashboard. This repository currently includes the Phase 1 dataset profile and development sample.

## Phase 1 setup

```bash
cd InfraSight
mkdir -p data/raw data/processed data/sample docs scripts tests
```

Download and verify the source archive:

```bash
curl -fL --retry 3 \
  'https://zenodo.org/records/8196385/files/BGL.zip?download=1' \
  -o data/raw/BGL.zip

printf '%s  %s\n' '4452953c470f2d95fcb32d5f6e733f7a' 'data/raw/BGL.zip' | md5sum -c -
unzip -n data/raw/BGL.zip -d data/raw
```

Profile the smoke sample and full source:

```bash
python3 scripts/profile_bgl.py data/sample/bgl_smoke.log
python3 scripts/profile_bgl.py data/raw/BGL.log | tee docs/bgl_profile.json
```

## Phase 1 deliverables

- `docs/bgl_profile.json`: measured full-dataset profile.
- `docs/bgl_smoke_profile.json`: measured 2,000-line smoke profile.
- `docs/bgl_raw_preview.txt`: first five raw lines; no full dataset contents.
- `docs/dataset_analysis.md`: provenance, format, quality findings, and modeling implications.
- `data/sample/bgl_smoke.log`: parser-development preview.
- `data/sample/bgl_100k.log`: chronological 100,000-line pipeline-development sample.

Raw and generated data are excluded by `.gitignore`.

## Infrastructure startup

Copy the environment template and start PostgreSQL plus the pipeline container:

```bash
cp .env.example .env
docker compose up -d --build postgres
docker compose run --rm pipeline
```

The pipeline container runs a Spark-to-PostgreSQL write/read smoke test. PostgreSQL data persists in the `postgres_data` volume.

## Phase 4: scheduled Bronze ingestion

The `ingestion` service reads `/app/data/raw/BGL.log` in bounded line-range batches, defaulting to 10,000 rows every 120 seconds. It runs one batch synchronously per schedule tick. Set `BGL_BATCH_SIZE` and `BGL_INTERVAL_SECONDS` in `.env` to tune the local demo schedule.

Start the scheduler:

```bash
docker compose up -d --build ingestion
docker compose logs -f ingestion
```

Run exactly one batch (useful for controlled demos):

```bash
docker compose run --rm pipeline python3 scripts/ingest_bgl.py --once
```

The first run computes the source SHA-256. The default source id is `bgl`; it is tied to that immutable content hash. If the file changes, choose a new `BGL_SOURCE_ID` rather than silently continuing a different source.

Inspect batch history and the durable cursor:

```bash
docker compose exec postgres psql -U infrasight -d infrasight -c \
  'SELECT batch_id, start_line, end_line, status, row_count, inserted_count, replay_count FROM ops.ingestion_batches ORDER BY started_at;'
docker compose exec postgres psql -U infrasight -d infrasight -c \
  'SELECT source_id, next_line, byte_offset, eof FROM ops.ingestion_sources;'
```

Replay a completed batch safely without changing the source cursor:

```bash
docker compose run --rm pipeline python3 scripts/ingest_bgl.py --replay-batch BATCH_ID
```

The PostgreSQL advisory lock prevents two scheduler processes from overlapping. Spark writes into an isolated staging table; Bronze rows, batch completion, and cursor advancement commit together. Source-line keys make retries and replays idempotent. Batch failures leave the cursor unchanged, so the same range is retried.

Stop and remove containers while preserving data:

```bash
docker compose down
```

Reset all local data (destructive):

```bash
docker compose down -v
```

## Architecture and metric definitions

See `docs/architecture.md` for use cases, data contracts, metric definitions, reconciliation rules, and acceptance tests.

## Phase 5: Silver transformation

After Bronze batches are completed, run one Silver batch:

```bash
docker compose run --rm pipeline python3 scripts/transform_silver.py --once
```

For Docker-managed batch processing, start the one-shot Silver service:

```bash
docker compose run --rm silver
```

Replay a completed Silver batch safely:

```bash
docker compose run --rm pipeline python3 scripts/transform_silver.py --replay-batch BATCH_ID
```

Silver preserves legitimate repeated log messages, but uses `(source_id, line_number)` for replay idempotency. Rows with an unexpected field count or invalid epoch are stored in `silver.rejected_logs`. A completed batch is reconciled as: Bronze rows = accepted Silver logs + rejected rows.

## Phase 6: Gold data marts and SQL analytics

Refresh the Gold marts from the current Silver population:

```bash
docker compose run --rm pipeline python3 scripts/refresh_gold.py
```

The refresh service can also be started as a one-shot container:

```bash
docker compose run --rm gold
```

Available Gold tables:

- `gold.hourly_log_stats`: hourly UTC totals, alert counts, error counts, and rates.
- `gold.node_hourly_stats`: node-hour totals and severity/alert rates.
- `gold.event_pattern_stats`: event type/component frequencies and time coverage.
- `gold.pipeline_run_summary`: Bronze/Silver reconciliation by batch.
- `gold.refresh_runs`: refresh status and row counts for auditability.

Gold refreshes are transactional. Re-running the refresh truncates and rebuilds the marts from Silver, so repeated runs produce stable counts. The script fails if hourly totals do not match Silver or any pipeline batch is unreconciled.

## Phase 9: integration and testing

Run the complete unit and integration suite:

```bash
docker compose run --rm pipeline python3 -m unittest discover -s tests -v
```

Run the live database reconciliation check:

```bash
docker compose run --rm pipeline python3 scripts/integration_check.py
```

Measured results are documented in `docs/phase9_integration_results.md`. They cover the loaded 60,270-row population, replay idempotency, medallion reconciliation, service restart persistence, and Gold-only serving.

## Phase 8: Streamlit dashboard

Build and start the Gold-only dashboard:

```bash
docker compose up -d --build dashboard
```

Open `http://localhost:8501`. The dashboard connects as `infrasight_gold_reader` and is allowed to read only the Gold schema. It provides Overview, Nodes & Events, Anomalies, and Pipeline Status tabs.

Refresh the data before viewing recent results:

```bash
docker compose run --rm pipeline python3 scripts/refresh_gold.py
docker compose run --rm pipeline python3 scripts/run_anomaly_baseline.py
```

The dashboard uses no hardcoded KPI values. All charts and tables come from Gold tables, and the source coverage/pipeline status reflect the real replay database.

## Phase 7: anomaly baseline and evaluation

Build 5-minute global window features and a rolling historical z-score baseline:

```bash
docker compose run --rm pipeline python3 scripts/run_anomaly_baseline.py
```

The one-shot Compose service is also available:

```bash
docker compose run --rm anomaly
```

Outputs are published only to Gold:

- `gold.ml_features`: log count, distinct event-pattern count, repeated-message frequency, and alert-window truth.
- `gold.anomaly_results`: rolling mean, population standard deviation, threshold, z-score, anomaly flag, and model version.
- `gold.anomaly_evaluation`: precision, recall, F1, and confusion counts on the final 30 percent held out chronologically.

BGL alert labels are used only for truth/evaluation; they are not input features. The current implementation is a transparent statistical baseline, not Isolation Forest or outage prediction.

## Phase 10: final report and presentation

- Complete report: `docs/final_report.md`
- 10-minute slide outline: `docs/presentation.md`
- Live demo and backup checklist: `docs/demo_rehearsal.md`
- Presentation slides: `docs/InfraSight_Presentation.pptx`
- Presentation PDF backup: `docs/InfraSight_Presentation.pdf`
- Dashboard screenshots: `docs/screenshots/`

Rehearse in the recommended 10-minute sequence, then use the dashboard and integration commands in `docs/demo_rehearsal.md` as the primary evidence. Keep screenshots from the Overview, Anomaly, and Pipeline Status tabs as presentation backups.

## Data scope

The BGL source is a fixed historical archive. InfraSight uses scheduled replay and micro-batches, not live telemetry. Dashboard and anomaly outputs are analytical summaries and must not be presented as live CPU, memory, uptime, or outage prediction claims.
