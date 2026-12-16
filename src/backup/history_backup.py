# Databricks notebook source
# MAGIC %md
# MAGIC # Workday history tables (RCH-owned system of record)
# MAGIC
# MAGIC Lakeflow Connect destination tables mirror Workday *as it is today*: they're owned by the
# MAGIC pipeline (deleting it drops them) and a full refresh only re-pulls what Workday still has.
# MAGIC `DEEP CLONE` isn't supported on them (HCM = materialized views, Reports = streaming tables).
# MAGIC
# MAGIC This job keeps a **grow-only history table** `hist_<table>` per connector table:
# MAGIC
# MAGIC * Each run fingerprints every row (`_row_hash`, column-order independent).
# MAGIC * New/changed rows are inserted with `_valid_from`; rows that disappeared from the source
# MAGIC   (changed **or purged in Workday**) get `_valid_to` and `_is_current = false`. Nothing is deleted.
# MAGIC * Works for every table without per-table keys; unchanged runs write nothing.
# MAGIC * With `compat_root` set, Compatibility Mode writes the history table to S3 as Delta + Iceberg,
# MAGIC   so the open files contain the full history too.
# MAGIC
# MAGIC ```sql
# MAGIC -- current state (what Workday has now)
# MAGIC SELECT * FROM hist_hcm_workers WHERE _is_current;
# MAGIC -- as of a date
# MAGIC SELECT * FROM hist_hcm_workers
# MAGIC WHERE _valid_from <= '2027-01-15' AND (_valid_to IS NULL OR _valid_to > '2027-01-15');
# MAGIC -- records Workday no longer has
# MAGIC SELECT * FROM hist_hcm_workers h WHERE NOT _is_current
# MAGIC   AND NOT EXISTS (SELECT 1 FROM hist_hcm_workers c WHERE c._is_current AND c.id = h.id);
# MAGIC ```

# COMMAND ----------

dbutils.widgets.text("catalog", "users")
dbutils.widgets.text("schema", "clint_whetten")
dbutils.widgets.text("table_prefixes", "hcm_,raas_")
dbutils.widgets.text("compat_root", "")
dbutils.widgets.text("export_root", "")

# COMMAND ----------

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
prefixes = tuple(p.strip() for p in dbutils.widgets.get("table_prefixes").split(",") if p.strip())
compat_root = dbutils.widgets.get("compat_root").rstrip("/")
export_root = dbutils.widgets.get("export_root").rstrip("/")
META = ("_row_hash", "_valid_from", "_valid_to", "_is_current")

# One timestamp for the whole run: stamped into _valid_from/_valid_to and used as the export folder,
# so each run's changes can be selected exactly.
_ts = spark.sql("""
    SELECT current_timestamp() AS ts,
           date_format(to_utc_timestamp(current_timestamp(), current_timezone()),
                       "yyyyMMdd'T'HHmmss'Z'") AS folder
""").first()
RUN_TS = f"TIMESTAMP'{_ts.ts.isoformat(sep=' ')}'"
RUN_FOLDER = f"run_ts={_ts.folder}"
print(f"Run timestamp {_ts.ts} -> export folder {RUN_FOLDER}")


def fq(name):
    return f"`{catalog}`.`{schema}`.`{name}`"


sources = sorted(
    r.tableName
    for r in spark.sql(f"SHOW TABLES IN `{catalog}`.`{schema}`").collect()
    if r.tableName.startswith(prefixes) and not r.isTemporary
)
print(f"Tracking history for {len(sources)} tables: {sources}")

# COMMAND ----------


def history_source_sql(src):
    """Source rows + row fingerprint + SCD2 columns, one row per distinct fingerprint."""
    cols = sorted(c for c in spark.table(fq(src)).columns if c not in META)
    row_hash = "sha2(to_json(named_struct(" + ", ".join(f"'{c}', s.`{c}`" for c in cols) + ")), 256)"
    return f"""
        SELECT * EXCEPT (_rn) FROM (
          SELECT s.*, {row_hash} AS _row_hash,
                 {RUN_TS} AS _valid_from,
                 CAST(NULL AS TIMESTAMP) AS _valid_to,
                 true AS _is_current,
                 row_number() OVER (PARTITION BY {row_hash} ORDER BY 1) AS _rn
          FROM {fq(src)} s
        ) WHERE _rn = 1"""


def export_changes(hist):
    """Write this run's changes as Parquet to <export_root>/<hist>/run_ts=<UTC timestamp>/.

    Files are written once and never rewritten; each run gets its own folder. The first export for a
    table is a baseline of all current rows. Runs with no changes write nothing.
    """
    table_root = f"{export_root}/{hist}"
    try:
        has_exports = len(dbutils.fs.ls(table_root)) > 0
    except Exception:  # folder doesn't exist yet
        has_exports = False

    if has_exports:
        rows_sql = f"""
            SELECT 'new_version' AS _change, * FROM {fq(hist)} WHERE _valid_from = {RUN_TS}
            UNION ALL
            SELECT 'closed' AS _change, * FROM {fq(hist)} WHERE _valid_to = {RUN_TS}"""
    else:
        rows_sql = f"SELECT 'baseline' AS _change, * FROM {fq(hist)} WHERE _is_current"

    n = spark.sql(f"SELECT count(*) AS n FROM ({rows_sql})").first().n
    if n:
        spark.sql(f"INSERT OVERWRITE DIRECTORY '{table_root}/{RUN_FOLDER}' USING PARQUET {rows_sql}")
    return n


results = []
for src in sources:
    hist = f"hist_{src}"
    source_sql = history_source_sql(src)

    if not spark.catalog.tableExists(f"{catalog}.{schema}.{hist}"):
        props = {"delta.enableChangeDataFeed": "true"}
        if compat_root:
            props |= {
                "delta.universalFormat.enabledFormats": "compatibility",
                "delta.universalFormat.compatibility.location": f"{compat_root}/{hist}",
            }
        tblprops = ", ".join(f"'{k}' = '{v}'" for k, v in props.items())
        spark.sql(f"""
            CREATE TABLE {fq(hist)} TBLPROPERTIES ({tblprops})
            COMMENT 'Grow-only SCD2 history of {catalog}.{schema}.{src} (workday-demo history_backup job)'
            AS {source_sql} LIMIT 0
        """)

    # Insert new/changed rows; close rows that are no longer in the source. Never deletes.
    # Schema evolution adds new source columns (changes every fingerprint once).
    m = spark.sql(f"""
        MERGE WITH SCHEMA EVOLUTION INTO {fq(hist)} t
        USING ({source_sql}) s
        ON t._row_hash = s._row_hash AND t._is_current
        WHEN NOT MATCHED THEN INSERT *
        WHEN NOT MATCHED BY SOURCE AND t._is_current
          THEN UPDATE SET t._is_current = false, t._valid_to = {RUN_TS}
    """).first()

    if compat_root:
        # Write the Delta + Iceberg copy now instead of waiting for the async refresh.
        spark.sql(f"REFRESH TABLE {fq(hist)} SYNC UNIFORM")

    exported = export_changes(hist) if export_root else None
    results.append((src, hist, m["num_inserted_rows"], m["num_updated_rows"], exported))

# COMMAND ----------

display(spark.createDataFrame(
    results, "source string, history_table string, inserted long, closed long, exported long"))
