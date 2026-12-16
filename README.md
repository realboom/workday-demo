# workday-demo

Lakeflow Connect demo for **Workday HCM** (Beta) and **Workday Reports (RaaS)**, packaged as a
Databricks Asset Bundle.

## What it deploys

| Resource | Purpose |
|---|---|
| `workday_hcm_demo_pipeline` | HCM connector → `hcm_*` tables (workers, positions, org, managers, job profiles, time-off balances) |
| `workday_reports_demo_pipeline` | RaaS connector → `raas_*` tables (active employees, review ratings, time-off by country) |
| `workday_gold_pipeline` | Serverless SQL SDP → `gold_*` materialized views (below) |
| `workday_backup_snapshots` job | Daily snapshot of every `hcm_*`/`raas_*` table into `bkp_*` Delta tables (90-day history) + optional Compatibility Mode Delta/Iceberg copy in S3 (paused) |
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

## Backup

Lakeflow Connect destination tables are owned by the pipeline: deleting the pipeline drops them and
a full refresh rebuilds them from the source. `DEEP CLONE` is not supported on them (HCM tables land
as materialized views, Reports tables as streaming tables). `src/backup/snapshot_backup.py` copies
each table into an independent `bkp_<table>` Delta table on a schedule:

```sql
SELECT * FROM bkp_hcm_workers TIMESTAMP AS OF '2026-12-16';  -- any day within retention
RESTORE TABLE bkp_hcm_workers TO VERSION AS OF 3;
```

With `backup_compat_root` set, Compatibility Mode writes a read-only Delta + Iceberg copy of each
backup table to S3 (latest version only); the job runs `REFRESH TABLE ... SYNC UNIFORM` so the copy
is current when it finishes.
