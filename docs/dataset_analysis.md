# BGL Dataset Analysis

## Provenance

- Source: Blue Gene/L RAS logs distributed by Loghub and hosted on Zenodo.
- Official repository: https://github.com/logpai/loghub/tree/master/BGL
- Archive: https://zenodo.org/records/8196385
- Archive downloaded as `data/raw/BGL.zip`.
- ZIP MD5: `4452953c470f2d95fcb32d5f6e733f7a` (verified).
- Extracted file: `data/raw/BGL.log`.
- Extracted-file SHA-256: `666130b15ef44eb32fd02bd053e6c6e007c37696b5e7e8b9d8e45b729876a5d2`.
- Academic use and attribution are retained according to the Loghub source notice.

## Classification

The source is a fixed, bounded historical log archive. It is not live infrastructure telemetry. InfraSight will process it as replayed micro-batches: scheduled ticks will advance a manifest sequentially, while the original event timestamps remain unchanged.

## Measured archive contents

- Published full-data size in the plan: 708.76 MiB and 4,747,963 lines.
- Measured extracted size: 709 MiB.
- Measured line count: 4,747,963.
- Published line count matches the measured line count.
- The archive also contains `README.md`.

## Measured profile

The streaming profile in `scripts/profile_bgl.py` produced:

- Basic parser accepted: 4,713,493 rows.
- Basic parser rejected: 34,470 rows.
- Non-alert rows (`-`): 4,365,033.
- Alert/category rows: 348,460.
- Alert rate among accepted rows: approximately 7.39%.
- Distinct nodes: 69,252.
- Earliest epoch converted to UTC: 2005-06-03 22:42:50 UTC.
- Latest epoch converted to UTC: 2006-01-04 16:00:05 UTC.
- No out-of-order epoch steps were found in file order.

The measured profile is stored in `bgl_profile.json`. A raw five-line preview is stored in `bgl_raw_preview.txt`.

## File format

The normal logical fields are:

1. Label
2. Epoch timestamp
3. Text date
4. Node
5. Text time
6. Node repeat / identifier
7. Event type
8. Component
9. Level
10. Message content

The parser should use whitespace splitting with a maximum of nine splits so message text remains intact. A 34,470-row subset splits into only nine fields and currently requires quarantine; these records have no message content field. No invalid epoch values were found among valid-length records.

## Development subsets

- Smoke preview: `data/sample/bgl_smoke.log`, 2,000 rows.
- Chronological 100,000-row analytics sample: `data/sample/bgl_100k.log`.
- The smoke preview contains no alert/category rows, so it is suitable only for parser smoke testing.
- The 100,000-row sample contains 97,391 non-alert rows and 2,609 alert/category rows.
- Both the smoke sample and 100,000-row sample preserve original source line identity and chronological file order.

## Quality observations

- 4,713,493 rows use the normal ten-field shape.
- 34,470 rows use a nine-field shape and will be quarantined with an explanatory parse reason.
- The epoch, textual date, and textual time fields are not assumed to represent the same timezone. A UTC conversion of epoch values does not consistently match the stored date field, so Epoch should remain the primary event-time reference for implementation and timezone assumptions should be documented rather than inferred.
- The smoke preview and 100,000-row sample cover only about two days and are not representative of the full 214-day source period.
- Legitimate repeated messages must remain as separate fact rows; deduplication must target replayed `(source_id, line_number)` records, not repeated log content.
- Level values include normal values such as `INFO`, `FATAL`, `WARNING`, `SEVERE`, and `ERROR`, plus occasional malformed/shifted tokens. Severity normalization requires validation rather than trusting an undocumented mapping.
- Alert/category status should come from the label field. `-` denotes non-alert records. Severity is not the same as alert status.

## Parser and modeling implications

- Bronze retains the exact raw line, source hash, source line number, batch identity, and ingestion timestamp.
- Silver quarantine captures the source key and parse failure reason.
- Silver/Bronze reconciliation will be tested per batch: Bronze rows equal accepted Silver rows plus rejected rows.
- Chronological train/validation/test splits must be used for anomaly evaluation.
- The full dataset is a stretch goal for scale testing; the pipeline will be validated first on 2,000 and 100,000-row subsets.

## Limitations

- The dataset is historical and bounded, not live telemetry.
- It does not provide CPU, memory, uptime, or real outage ground truth.
- The nine-field records represent a quality limitation rather than a lossless parsing result.
- Anomaly labels should be derived only from an explicitly documented window rule, with BGL labels kept separate from model features to avoid label leakage.
