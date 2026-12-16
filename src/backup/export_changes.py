# Databricks notebook source
# MAGIC %md
# MAGIC # Export history changes as append-only Parquet files
# MAGIC
# MAGIC Runs after `history_backup` in the same job. For each `hist_<table>` it writes the rows that run
# MAGIC opened or closed to `<export_root>/hist_<table>/run_ts=<yyyyMMddTHHmmssZ>/` with a `_change` column
# MAGIC (`baseline` on a table's first export, then `new_version` / `closed`).
# MAGIC
# MAGIC * **Retry-safe:** a retry rewrites the same `run_ts` folder; the baseline check ignores the current
# MAGIC   run's own folder, so a half-written baseline is redone as a baseline.
# MAGIC * **Re-export a past run:** run this notebook on its own with `run_ts` (e.g. `2026-12-16 01:33:28.123456`)
# MAGIC   to rebuild that run's folder from the history tables.
# MAGIC * Runs with no changes write nothing. Nothing in Databricks rewrites or deletes older folders.

# COMMAND ----------

dbutils.widgets.text("catalog", "users")
dbutils.widgets.text("schema", "clint_whetten")
dbutils.widgets.text("export_root", "")
dbutils.widgets.text("run_ts", "")  # optional override; default = task value from history_backup

# COMMAND ----------

from datetime import datetime, timezone

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
export_root = dbutils.widgets.get("export_root").rstrip("/")

if not export_root:
    dbutils.notebook.exit("export_root not set; change-file export disabled")

override = dbutils.widgets.get("run_ts").strip()
if override:
    # Re-exporting a past run by hand: derive the folder the same way history_backup does (UTC session).
    run_ts = override
    run_folder = f"run_ts={datetime.fromisoformat(run_ts).replace(tzinfo=timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
else:
    run_ts = dbutils.jobs.taskValues.get(taskKey="history_backup", key="run_ts", debugValue="")
    run_folder = dbutils.jobs.taskValues.get(taskKey="history_backup", key="run_folder", debugValue="")
if not run_ts or not run_folder:
    raise ValueError("No run_ts: run inside the job after history_backup, or pass run_ts explicitly")
RUN_TS = f"TIMESTAMP'{run_ts}'"

tables = dbutils.jobs.taskValues.get(taskKey="history_backup", key="history_tables", default=None, debugValue=None)
if not tables:
    tables = sorted(r.tableName for r in spark.sql(f"SHOW TABLES IN `{catalog}`.`{schema}` LIKE 'hist_*'").collect())
print(f"Exporting run {run_ts} ({run_folder}) for {len(tables)} tables")


def fq(name):
    return f"`{catalog}`.`{schema}`.`{name}`"


def prior_exports(table_root):
    """Folders from earlier runs (ignores this run's own folder so retries stay correct)."""
    try:
        return [f for f in dbutils.fs.ls(table_root) if f.name.rstrip("/") != run_folder]
    except Exception:  # folder doesn't exist yet
        return []

# COMMAND ----------

results = []
for hist in tables:
    table_root = f"{export_root}/{hist}"
    if prior_exports(table_root):
        kind = "changes"
        rows_sql = f"""
            SELECT 'new_version' AS _change, * FROM {fq(hist)} WHERE _valid_from = {RUN_TS}
            UNION ALL
            SELECT 'closed' AS _change, * FROM {fq(hist)} WHERE _valid_to = {RUN_TS}"""
    else:
        kind = "baseline"
        rows_sql = f"SELECT 'baseline' AS _change, * FROM {fq(hist)} WHERE _is_current"

    n = spark.sql(f"SELECT count(*) AS n FROM ({rows_sql})").first().n
    if n:
        # OVERWRITE of this run's own folder only: makes retries idempotent.
        spark.sql(f"INSERT OVERWRITE DIRECTORY '{table_root}/{run_folder}' USING PARQUET {rows_sql}")
    results.append((hist, kind, n, f"{table_root}/{run_folder}" if n else None))

display(spark.createDataFrame(results, "history_table string, kind string, rows long, folder string"))
