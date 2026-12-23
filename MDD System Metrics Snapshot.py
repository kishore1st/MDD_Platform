# Databricks notebook source
# COMMAND ----------

# MAGIC %md
# MAGIC # MDD System Metrics Snapshot
# MAGIC
# MAGIC **Purpose:** snapshots system telemetry into `{catalog}.ops.sys_*` tables so the *MDD Ops Views Refresh Job* (run by the bundle service principal `mdd-deploy-github`, which has no access to `system.*` schemas) can build `v_storage_footprint` and `v_file_lifecycle_cost` from **exact** data.
# MAGIC
# MAGIC **Run-as:** must execute under an identity with system-table access (the scheduled job runs as the workspace owner). It is intentionally NOT part of the DAB bundle - bundle jobs run as the deploy SP, which cannot read `system.*`.
# MAGIC
# MAGIC **Idempotent:** re-running replaces each snapshot atomically; on failure the previous snapshot stays in place, so the ops views keep building from the last good data.

# COMMAND ----------

# Parameters - adjust only these
dbutils.widgets.text("catalog_name", "vulcan_mdd", "MDD catalog (job passes Vulcan_MDD)")
CAT = dbutils.widgets.get("catalog_name").strip() or "vulcan_mdd"
READER_SP = "`ba632d02-0196-47e3-b1ae-2029aa9da2bc`"  # mdd-deploy-github (bundle SP, reads the snapshots)

SNAPSHOTS = {
    # target table          system source                         used by
    "sys_table_metrics": ("system.storage.table_metrics_history", "v_storage_footprint (exact bytes / file counts)"),
    "sys_billing_usage": ("system.billing.usage",                 "v_file_lifecycle_cost (actual DBUs per job)"),
    "sys_list_prices":   ("system.billing.list_prices",           "v_file_lifecycle_cost (DBU list prices)"),
}

for tgt, (src, why) in SNAPSHOTS.items():
    spark.sql(f"CREATE OR REPLACE TABLE {CAT}.ops.{tgt} AS SELECT *, current_timestamp() AS _snapshot_ts FROM {src}")
    n = spark.sql(f"SELECT count(*) FROM {CAT}.ops.{tgt}").collect()[0][0]
    print(f"{CAT}.ops.{tgt}: {n} rows  <-  {src}   ({why})")
    # the ops views are created by the bundle SP, so it must be able to read every snapshot
    spark.sql(f"GRANT SELECT ON TABLE {CAT}.ops.{tgt} TO {READER_SP}")

print("Snapshots refreshed; SELECT granted to mdd-deploy-github.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Operations
# MAGIC * **Schedule:** daily 02:30 UTC (`MDD System Metrics Snapshot Job`) - lands before the 03:00 UTC *MDD Ops Views Refresh Job*.
# MAGIC * **Failure mode:** if this job fails (lost system-table access), the ops views keep building from the last good snapshot - exact data resumes on the next successful run.
# MAGIC * **Adding more system data:** extend `SNAPSHOTS`; the grant loop covers new tables automatically.
