# InfraSight — Demo Rehearsal and Submission Checklist

## Pre-demo setup

1. Connect the machine to power and internet.
2. From the project directory, start PostgreSQL and the dashboard:

```bash
cd /home/thongking/Documents/I5-GIC/Data Mining - I5/Data_Mining_Project/InfraSight
docker compose up -d postgres dashboard
```

3. If a preloaded database is unavailable, refresh Gold and run the anomaly baseline:

```bash
docker compose run --rm pipeline python3 scripts/refresh_gold.py
docker compose run --rm pipeline python3 scripts/run_anomaly_baseline.py
```

4. Open `http://localhost:8501` in the browser.
5. Keep this terminal ready for reconciliation and replay queries.

## 10-minute speaking sequence

| Time | Demonstration |
|---|---|
| 0:00–1:00 | Problem, users, objective, scope boundaries |
| 1:00–2:30 | Dataset, source classification, profile findings |
| 2:30–4:30 | Architecture, Docker, PostgreSQL, PySpark lineage |
| 4:30–6:30 | Bronze/Silver/Gold evidence and reconciliation |
| 6:30–9:00 | Dashboard, anomaly baseline, and live/preloaded replay |
| 9:00–10:00 | Results, challenges, limitations, future work, Q&A |

## Live replay backup demo

Do not run the full archive during the presentation. Use a small one-shot replay:

```bash
docker compose run --rm pipeline python3 scripts/ingest_bgl.py --once --batch-size 1000
docker compose run --rm pipeline python3 scripts/transform_silver.py --once
docker compose run --rm pipeline python3 scripts/refresh_gold.py
docker compose run --rm pipeline python3 scripts/run_anomaly_baseline.py
```

## Reconciliation commands

```bash
docker compose run --rm pipeline python3 scripts/integration_check.py
```

Or use direct SQL:

```sql
SELECT count(*) AS bronze_rows FROM bronze.raw_logs;
SELECT count(*) AS silver_rows FROM silver.logs;
SELECT count(*) AS rejected_rows FROM silver.rejected_logs;
SELECT sum(log_count) AS hourly_total FROM gold.hourly_log_stats;
SELECT count(*) AS unreconciled_batches
FROM gold.pipeline_run_summary
WHERE NOT reconciled;
```

## Replay proof

```bash
docker compose exec postgres psql -U infrasight -d infrasight -c \
  "SELECT count(*) AS bronze_rows FROM bronze.raw_logs;"

docker compose run --rm pipeline python3 scripts/ingest_bgl.py \
  --replay-batch 9ddabc75c3998e6ae09cfc3475fbfa10

docker compose exec postgres psql -U infrasight -d infrasight -c \
  "SELECT replay_count FROM ops.ingestion_batches WHERE batch_id='9ddabc75c3998e6ae09cfc3475fbfa10';"
```

## Dashboard screenshots to capture

- Overview KPI cards and hourly trend.
- Nodes & Events top nodes and event patterns.
- Anomaly held-out metrics and scatter plot.
- Pipeline status: batch and reconciliation counts.
- Source and limitation caption.

## Backup evidence

Keep local copies/screenshots of:

- `docs/InfraSight_Presentation.pptx`
- `docs/InfraSight_Presentation.pdf`
- `docs/screenshots/overview.png`
- `docs/screenshots/anomalies.png`
- `docs/screenshots/pipeline_status.png`
- `docs/bgl_profile.json`
- `docs/dataset_analysis.md`
- `docs/phase9_integration_results.md`
- Dashboard overview
- Anomaly metrics
- Pipeline reconciliation
- Test suite output

## Final measured numbers

- 60,270 loaded prototype rows
- 60,270 Bronze and Silver rows
- 33 completed pipeline batches
- 27 Gold hourly rows
- 93 anomaly feature/result windows
- 16 unit/integration tests passed
- Held-out precision: 0.80
- Held-out recall: 0.40
- Held-out F1: 0.5333

Do not present 60,270 rows as a full-dataset benchmark or claim live infrastructure monitoring.

## Final submission gate

- [ ] Dataset provenance and hash documented.
- [ ] Architecture and medallion lineage documented.
- [ ] Bronze replay protection demonstrated.
- [ ] Silver quarantine and reconciliation demonstrated.
- [ ] Gold tables reconcile with Silver.
- [ ] Dashboard shows only real Gold data.
- [ ] Anomaly labels are separated from features.
- [ ] 16 tests have passed.
- [ ] Rehearsal completed in 10 minutes.
- [ ] Backup screenshots are available.
- [ ] Limitations are stated verbally and in the report.
