# DQ-05 — Air quality UTC correction

## Root cause

Air quality timestamps were parsed as UTC and then converted to timezone-naive values before PostgreSQL COPY. The target columns were `TIMESTAMP WITH TIME ZONE`, but the database session used a local timezone. PostgreSQL therefore interpreted the incoming timestamps as local time rather than UTC. The staging transformation also depended on the session timezone when converting timestamps.

## Code changes

- Explicitly set the ingestion connection timezone to UTC.
- Align the RAW column type declaration with `TIMESTAMP WITH TIME ZONE`.
- Make RAW freshness and future-timestamp checks timezone-aware.
- Explicitly convert RAW timestamps to UTC before hourly aggregation in the dbt staging macro.
- Add regression tests for air quality ingestion.

Implementation commit: `2ad0752` (`fix: enforce UTC handling in air quality ingestion and staging`).

## Data recovery

A logical backup was created on 2026-12-04 and successfully restored into a separate PostgreSQL database before any production RAW changes.

The recovery dataset was built from a pinned upstream archive revision (`4a25905722436afe6fc9f880bea9b5fde6642e31`). Seven pollutants were recovered from 2026-11-07 00:00 UTC onward. TSP was reconciled against the complete current archive: 172 observations absent from the upstream archive were removed, while existing retained observations were preserved. H2S and weather data were outside the repair scope.

The repair replaced the affected records and synchronized the eight corresponding watermarks in a single transaction. ETags were cleared to force the next incremental fetch. Both air quality DAGs were paused during the repair.

| Metric | Result |
| --- | ---: |
| Recovery staging records | 147,358 |
| RAW records before repair | 2,599,556 |
| Deleted records | 87,755 |
| Inserted records | 104,124 |
| RAW records after repair | 2,615,925 |
| Net change | +16,369 |
| Synchronized watermarks | 8 |

## Recovery utilities

These scripts document a **one-time, incident-specific repair**, not a general-purpose migration or a recurring pipeline.

| Script | Purpose |
| --- | --- |
| `recovery_dq05_load.py` | Prepare and load the pinned recovery dataset. |
| `recovery_dq05_compare.py` | Compare recovery records with existing RAW data. |
| `recovery_dq05_pm10_audit.py` | Investigate historical PM10 source discrepancies. |
| `recovery_dq05_apply.sql` | Rehearse the repair in the restored test database. |
| `recovery_dq05_apply_prod.sql` | Document the production repair transaction. |
| `recovery_dq05_verify.sql` | Verify the repaired test data. |
| `recovery_dq05_verify_prod.sql` | Verify the repaired production data. |
| `recovery_dq05_verify_history.sql` | Compare monthly hashes of retained historical records. |

### Safety and reproducibility

The recovery requires a compatible pre-repair database snapshot and the pinned recovery dataset. The apply scripts contain database-name guards, expected row counts and watermarks, table locks, and transaction-level checks. Both are distributed with `ROLLBACK` as their final statement.

Do not run these scripts as routine maintenance, change `ROLLBACK` to `COMMIT`, or rerun the recovery against an already repaired database. The verification scripts also assume the incident-specific dataset and recovery boundary; they are not intended as ongoing reconciliation checks after new data arrives.

## Validation results

- Logical backup restored successfully; all nine pollutant row counts and unique key indexes verified.
- Transaction rehearsed with both ROLLBACK and COMMIT in the test database.
- Production repair rehearsed with ROLLBACK before COMMIT.
- All 104,124 inserted records matched the recovery dataset across all 14 fields.
- All 43,234 retained TSP keys matched the upstream recovery dataset.
- All 493 monthly historical checksum results matched before and after repair.
- Eight repaired watermarks matched the maximum RAW timestamps; H2S was preserved.
- Python regression suite: 21 tests passed.
- PostgreSQL dbt build: 15 models and 133 data tests passed (148 successful steps, zero errors or warnings).
- Airflow local DAG test: 21 tasks succeeded; no new or updated RAW records were reported. Post-run recovery verification found no discrepancies.

## Remaining limitations and follow-up

The local DAG test confirmed repeat-load behavior, but did not exercise insertion of genuinely new measurements or scheduled execution through CeleryExecutor. These require verification after routine ingestion resumes.

- **DQ-06:** historical upstream corrections and deletions require a dedicated source-to-RAW reconciliation mechanism. Historical discrepancies outside the recovery scope were not repaired here.
- **INFRA-05:** approximately 133.93 GiB of PostgreSQL relation files without a current catalog mapping were identified. Physical storage cleanup and root-cause analysis remain separate tasks. No PostgreSQL data files were manually deleted.

Database backups and recovery data are retained separately from this repository. No credentials or database dumps are intended to be committed.
