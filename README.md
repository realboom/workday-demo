# workday-demo

Lakeflow Connect demo for **Workday HCM** (Beta) and **Workday Reports (RaaS)**, packaged as a
Databricks Asset Bundle.

## What it deploys

| Resource | Purpose |
|---|---|
| `workday_hcm_demo_pipeline` | HCM connector → `hcm_*` tables (workers, positions, org, managers, job profiles, time-off balances) |
| `workday_reports_demo_pipeline` | RaaS connector → `raas_*` tables (active employees, review ratings, time-off by country) |
| `workday_gold_pipeline` | Serverless SQL SDP → `gold_*` materialized views (below) |
| `workday_history_backup` job | Grow-only SCD2 history of every `hcm_*`/`raas_*` table in `hist_*` Delta tables (never deletes; keeps records purged from Workday) + optional Compatibility Mode Delta/Iceberg copy in S3 (paused) |
| `workday_demo_ingest_full_refresh` job | Demo: full refresh of both connectors (reload from Workday), then gold |
| `workday_demo_reset_backup` job | Demo only, destructive: drops `hist_*` tables and deletes their change-file folders so the next history run recreates baselines |
| `workday_demo_ingest` job | Runs both ingest pipelines in parallel, then gold (daily schedule, **paused**) |

### Gold layer (`src/gold/workday_gold.sql`)

| MV | Source | Grain |
|---|---|---|
| `gold_position_orgs` | HCM | Position → supervisory org / cost center / company / region |
| `gold_dim_worker` | HCM | Worker + primary position + orgs + manager |
| `gold_headcount_by_org` | HCM | Active headcount & FTE by region / org / worker type / mgmt level |
| `gold_hires_terms_by_year` | HCM | Hires, voluntary/involuntary/regrettable terms by year & region |
| `gold_manager_span` | HCM | Direct reports per manager |
| `gold_talent_by_org` | Reports | Avg rating, high-potential, compa-ratio by supervisory org |
| `gold_org_scorecard` | HCM + Reports | Headcount, attrition, rating, compa-ratio per supervisory org |
| `gold_time_off_balances` | Reports | Worker × time-off plan (nested array exploded) |

HCM tables key workers by Workday WID; the demo custom reports expose only Employee ID and
names, so HCM and Reports join at **supervisory org** (names match 1:1). Add the Worker WID to
a custom report to join at worker level.

Uses the Field Eng shared demo connections `workday_hcm_demo` and `workday_raas_demo` in
`e2-demo-field-eng`. Never point this at Databricks' own Workday tenant.

## Run it

Tables land in an **existing** schema (`--var catalog=… --var schema=…`, default `users.clint_whetten`). The bundle does not create a schema because the Field Eng `users` catalog is at its schema quota.

Set the RaaS base URL (tenant + report owner) locally. It is intentionally not committed:

```bash
mkdir -p .databricks/bundle/demo
cat > .databricks/bundle/demo/variable-overrides.json <<'JSON'
{ "raas_base_url": "https://<workday-host>/ccx/service/customreport2/<tenant>/<report-owner>" }
JSON
```

Optionally add `"backup_compat_root": "s3://<bucket>/<prefix>"` (a path under a UC external location
where you have `CREATE EXTERNAL TABLE`) to get open Delta + Iceberg copies of the backup tables.

The demo tenant URL is in the internal "Demo accounts for Lakeflow Connect" doc.

```bash
databricks auth login --host https://e2-demo-field-eng.cloud.databricks.com --profile e2-demo-field-eng
export DATABRICKS_CONFIG_PROFILE=e2-demo-field-eng

databricks bundle validate
databricks bundle deploy
databricks bundle run workday_demo_job
```

You need `USE CONNECTION` on both connections (`workday_raas_demo` is granted per user; ask its owner).

Override the destination with `--var schema=<name>` (and `--var catalog=<name>`).

## Adding HCM tables

Append a `- table:` entry in `resources/workday_hcm_pipeline.yml`. Supported tables are listed
in the [connector reference](https://docs.databricks.com/aws/en/ingestion/lakeflow-connect/workday-hcm-reference).

## Adding reports

Add a `- report:` entry in `resources/workday_reports_pipeline.yml` with the report's
`source_url` (`?format=json`) and `primary_keys`. For incremental reports, add `sequence_by`
and `workday_report_parameters` (see the
[Reports pipeline docs](https://docs.databricks.com/aws/en/ingestion/lakeflow-connect/workday-reports-pipeline)).

## Backup / history (RCH-owned system of record)

Lakeflow Connect destination tables mirror Workday as it is today: they are owned by the pipeline
(deleting it drops them) and a full refresh only re-pulls what Workday still has. `DEEP CLONE` is not
supported on them (HCM tables land as materialized views, Reports tables as streaming tables).

`src/backup/history_backup.py` maintains a grow-only SCD2 table `hist_<table>` for each connector table:

* every run fingerprints each row (`_row_hash`, column-order independent);
* new or changed rows are inserted with `_valid_from`; rows that left the source (changed, or purged
  in Workday) get `_valid_to` and `_is_current = false`; nothing is ever deleted;
* no per-table keys needed; unchanged runs write nothing. A new source column changes every
  fingerprint once (one full set of new versions).

```sql
SELECT * FROM hist_hcm_workers WHERE _is_current;                       -- now
SELECT * FROM hist_hcm_workers
WHERE _valid_from <= '2027-01-15' AND (_valid_to IS NULL OR _valid_to > '2027-01-15');  -- as of
```

Downstream reports should read the `hist_*` tables, not the connector tables. With
`backup_compat_root` set, Compatibility Mode writes each history table to S3 as Delta + Iceberg
(so the open files contain the full history); the job runs `REFRESH TABLE ... SYNC UNIFORM`.

**Append-only change files (optional).** Set `history_export_root` and the job's `export_changes` task
(runs after `history_backup`, retried automatically, re-runnable for a past run via its `run_ts`
parameter) writes the rows each run opened or closed as Parquet to `<root>/hist_<table>/run_ts=<UTC yyyyMMddTHHmmssZ>/` with a `_change`
column (`baseline` on a table's first export, then `new_version` / `closed`). Files are written once,
one folder per run (safe for multiple runs per day), and runs with no changes write nothing. Unlike the
Compatibility Mode copy, nothing in Databricks rewrites or deletes these files.

```sql
SELECT _change, count(*) FROM read_files('s3://<root>/hist_hcm_workers/', format => 'parquet') GROUP BY 1;
```

## Demo run of show

1. Before the meeting: run `workday_demo_reset_backup`, then one normal `workday_demo_ingest` (checks the
   shared connections' tokens still work).
2. Ingestion: run `workday_demo_ingest_full_refresh` (both connectors reload from Workday, gold rebuilds).
3. History + change files: run `workday_history_backup` (creates `hist_*` + baseline folders + compatibility copies).
4. Full-reload point: run `workday_history_backup` again: no new rows, no new folders (identical data).
