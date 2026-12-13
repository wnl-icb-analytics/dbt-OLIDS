# OLIDS checks

Runtime checks that compare the new WNL pseudonymised feed against the legacy
`Data_Store_OLIDS` feed, and verify source freshness. Run against Snowflake outside
dbt.

## Running

```bash
source venv/Scripts/activate && python scripts/checks/run_checks.py
```

Options:

- `--check <name>` run a single check (name without `.sql`)
- `--verbose` show all rows, including `PASS`/`INFO` (hidden by default)
- `--csv <dir>` also write one CSV per check to `<dir>`

By default only `WARN`/`FAIL` rows print. The runner exits `1` if any check returns a
`FAIL` row, else `0`.

Credentials come from `.env` at the repo root: `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`,
`SNOWFLAKE_PASSWORD` (or external browser SSO if unset), `SNOWFLAKE_AUTHENTICATOR`,
`SNOWFLAKE_ROLE`, `SNOWFLAKE_WAREHOUSE`, `SNOWFLAKE_TARGET_DATABASE`. The checks read
the new feed from the landing cache `<TARGET_DATABASE>.LANDING`, so
build it first: `dbt build -s tag:landing`.

## Output contract

Every check returns these columns, in order (extra columns may follow):

| Column | Description |
|---|---|
| `check_name` | Check identifier |
| `table_name` | Table or domain checked |
| `test_subject` | What specifically is checked (e.g. a practice code) |
| `status` | `PASS`, `WARN`, `FAIL` or `INFO` |
| `metric_value` | Measured value |
| `threshold` | Target the metric is compared against |

## Checks

| File | What it does |
|---|---|
| `compare_legacy_row_counts.sql` | New vs legacy row count per table pair; legacy restricted to new-feed practices for attributable tables |
| `compare_legacy_practice_counts.sql` | New vs legacy row count per practice per table (full outer join, so practices missing from the new feed surface) |
| `practice_row_counts.sql` | New-feed row counts by practice over the 20 attributable tables, plus a per-table total |
| `source_freshness.sql` | Days since latest `source_extraction_date` per landing table |

Comparisons are aggregate only: patient IDs are rotated between feeds, so row-level
matching is not possible.

## Source contract drift

```bash
source venv/Scripts/activate && python scripts/checks/compare_sources_to_information_schema.py
```

Compares the `olids_pseudo` source in `models/sources.yml` against live
`INFORMATION_SCHEMA`. Run it after upstream releases to spot contract drift, and
regenerate `sources.yml` when needed. Missing declared tables and column differences
exit `1`. Undeclared live tables warn without blocking the build.

The scheduled workflow opens one GitHub issue per undeclared table. It reuses an
open issue without repeat comments. Issues stay open for review, even if the table
later disappears. `--report-json <path>` writes the table list for issue reporting.

## Audit history

The scheduled workflow retains current audit metrics in `AUDIT.AUDIT_*` and
appends each non-cancelled run that reaches dbt to:

- `AUDIT.PIPELINE_RUN_HISTORY`: run identity and step outcomes
- `AUDIT.WATERMARK_HISTORY`: source and landing watermarks by table
- `AUDIT.METRIC_HISTORY`: metric rows copied from each `AUDIT.AUDIT_*` table

Failed dbt tests are retained with a failed outcome because their models may
already have built. `AUDIT.PIPELINE_STATE` advances only after the build, data
lake publication and landing verification pass.

## Landing fingerprints

After verification, `record_landing_fingerprints.py` records one row in
`AUDIT.LANDING_FINGERPRINT_HISTORY` per successful attempt, landing table,
supplier dataset, publishing practice and source extraction timestamp.
It covers all 22 tables in `SNAPSHOT_TABLES`. Each run scans the current landing
tables once. Use the query tag `dbt_olids_landing_fingerprints` to track cost.

- `row_count` includes deleted rows. `deleted_rows` counts rows flagged as deleted.
- `id_hash` covers all IDs, including duplicates. `content_hash` covers every
  landing column except `lds_transform_datetime`, which changes with delivery.
  The first and last transform timestamps are recorded separately.
- Missing practice codes and extraction timestamps stay null. Five tables
  lack a publisher code and `PATIENT_PERSON` has no extraction timestamp.

Join to `AUDIT.PIPELINE_RUN_HISTORY` on `pipeline_name`, `run_id` and `run_attempt`
for the commit and build time. Compare two captured attempts with a full outer
join on the table and the three grouping fields, using null-safe equality.
Check for new and missing groups as well as changed hashes. Column additions,
removals or reordering can change the content hash. Matching hashes cannot
prove equality or detect changes to downstream mappings.

The capture replaces only the same attempt in one transaction. A failure
leaves a gap and warns in Actions. It does not change the watermark, daily
selection or monthly full refresh. Keep hashes and small groups in Snowflake.
Report only high-level totals outside the warehouse.
