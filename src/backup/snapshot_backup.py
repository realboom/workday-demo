# Databricks notebook source
# MAGIC %md
# MAGIC # Workday backup snapshots
# MAGIC
# MAGIC Lakeflow Connect destination tables are pipeline-owned: deleting the pipeline drops them,
# MAGIC and a full refresh rebuilds them from the source. `DEEP CLONE` isn't supported on them
# MAGIC (HCM lands as materialized views, Reports as streaming tables), so this job copies each
# MAGIC table into an independent Delta table (`bkp_<table>`):
# MAGIC
# MAGIC * **Independent of the pipeline** — survives pipeline deletion / full refresh.
# MAGIC * **Point-in-time restore** — every run is a new Delta version (`VERSION AS OF` / `TIMESTAMP AS OF`).
# MAGIC * **Open files in your S3** — Compatibility Mode writes Delta + Iceberg metadata to
# MAGIC   `<compat_root>/bkp_<table>` for any external reader.

# COMMAND ----------

dbutils.widgets.text("catalog", "users")
dbutils.widgets.text("schema", "clint_whetten")
dbutils.widgets.text("table_prefixes", "hcm_,raas_")
dbutils.widgets.text("compat_root", "")
dbutils.widgets.text("history_retention_days", "90")

# COMMAND ----------

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
prefixes = tuple(p.strip() for p in dbutils.widgets.get("table_prefixes").split(",") if p.strip())
compat_root = dbutils.widgets.get("compat_root").rstrip("/")
retention_days = int(dbutils.widgets.get("history_retention_days"))

sources = [
    r.tableName
    for r in spark.sql(f"SHOW TABLES IN `{catalog}`.`{schema}`").collect()
    if r.tableName.startswith(prefixes) and not r.isTemporary
]
print(f"Backing up {len(sources)} tables: {sources}")

# COMMAND ----------

for src in sorted(sources):
    bkp = f"bkp_{src}"
    props = {
        # keep enough history for point-in-time restore
        "delta.logRetentionDuration": f"interval {retention_days} days",
        "delta.deletedFileRetentionDuration": f"interval {retention_days} days",
    }
    if compat_root:
        props |= {
            "delta.universalFormat.enabledFormats": "compatibility",
            "delta.universalFormat.compatibility.location": f"{compat_root}/{bkp}",
        }
    tblprops = ", ".join(f"'{k}' = '{v}'" for k, v in props.items())
    # CREATE OR REPLACE keeps the Delta history and absorbs source schema changes.
    spark.sql(f"""
        CREATE OR REPLACE TABLE `{catalog}`.`{schema}`.`{bkp}`
        TBLPROPERTIES ({tblprops})
        COMMENT 'Backup snapshot of {catalog}.{schema}.{src} (workday-demo snapshot_backup job)'
        AS SELECT current_timestamp() AS _snapshot_at, * FROM `{catalog}`.`{schema}`.`{src}`
    """)
    if compat_root:
        # Write the Delta + Iceberg copy now instead of waiting for the async refresh
        # (first automatic generation can take up to an hour).
        spark.sql(f"REFRESH TABLE `{catalog}`.`{schema}`.`{bkp}` SYNC UNIFORM")
    n = spark.table(f"`{catalog}`.`{schema}`.`{bkp}`").count()
    print(f"{src} -> {bkp}: {n} rows")
