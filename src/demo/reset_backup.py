# Databricks notebook source
# MAGIC %md
# MAGIC # Demo reset: backup layer
# MAGIC
# MAGIC **Destructive. Demo use only.** Drops every `hist_*` table in the schema and deletes their
# MAGIC change-file folders under `export_root`, so the next `workday_history_backup` run recreates the
# MAGIC history tables and writes fresh baselines. Connector (`hcm_*`/`raas_*`) and gold tables are untouched.
# MAGIC
# MAGIC Compatibility Mode is switched off before each drop so Databricks purges that copy (after ~7 days);
# MAGIC recreated tables get a new `created=<timestamp>` compatibility folder, so there is no reuse conflict.

# COMMAND ----------

dbutils.widgets.text("catalog", "users")
dbutils.widgets.text("schema", "clint_whetten")
dbutils.widgets.text("export_root", "")
dbutils.widgets.text("confirm", "")  # must be "reset"

# COMMAND ----------

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
export_root = dbutils.widgets.get("export_root").rstrip("/")
if dbutils.widgets.get("confirm") != "reset":
    raise ValueError('Set confirm = "reset" to run this destructive reset')

hist_tables = sorted(
    r.tableName for r in spark.sql(f"SHOW TABLES IN `{catalog}`.`{schema}` LIKE 'hist_*'").collect()
)
print(f"Dropping {len(hist_tables)} history tables in {catalog}.{schema}")

for t in hist_tables:
    fq = f"`{catalog}`.`{schema}`.`{t}`"
    props = {r.key for r in spark.sql(f"SHOW TBLPROPERTIES {fq}").collect()}
    if "delta.universalFormat.enabledFormats" in props:
        spark.sql(f"ALTER TABLE {fq} UNSET TBLPROPERTIES ('delta.universalFormat.enabledFormats', "
                  f"'delta.universalFormat.compatibility.location')")
    spark.sql(f"DROP TABLE {fq}")
    print(f"  dropped {t}")

# COMMAND ----------

deleted = []
if export_root:
    try:
        folders = dbutils.fs.ls(export_root)
    except Exception:
        folders = []
    for f in folders:
        name = f.name.rstrip("/")
        if f.isDir() and name.startswith("hist_"):  # only our change-file folders
            dbutils.fs.rm(f.path, recurse=True)
            deleted.append(name)
print(f"Deleted {len(deleted)} change-file folders under {export_root or '(export disabled)'}: {deleted}")

dbutils.notebook.exit(f"dropped {len(hist_tables)} hist tables, deleted {len(deleted)} export folders")
