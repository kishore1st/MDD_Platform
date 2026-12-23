# Databricks notebook source
# COMMAND ----------

# MAGIC %md
# MAGIC # MDD System Metrics Snapshot
# MAGIC
# MAGIC **Purpose:** snapshots system telemetry into `{catalog}.ops.sys_*` tables so the *MDD Ops Views Refresh Job* (run by the bundle service principal `mdd-deploy-github`, which has no access to `system.*` schemas) can build all ops views from **exact** data. Backs `v_storage_footprint`, `v_file_lifecycle_cost`, `v_job_runs`, `v_task_runs`, `v_spark_performance`, `v_pii_access_list`, `v_job_cost` and `v_notifications`.
# MAGIC
# MAGIC **Run-as:** must execute under an identity with system-table access (the scheduled job runs as the workspace owner). It is intentionally NOT part of the DAB bundle - bundle jobs run as the deploy SP, which cannot read `system.*`.
# MAGIC
# MAGIC **Dynamic catalog mapping:** the catalog comes from the `catalog_name` widget (job passes `Vulcan_MDD`) - every table, view grant and reference below is derived from it, so the same notebook works in any target workspace.
# MAGIC
# MAGIC **Idempotent:** re-running replaces each snapshot atomically; on failure the previous snapshot stays in place, so the ops views keep building from the last good data.

# COMMAND ----------

# Parameters - adjust only these (dynamic catalog mapping: everything derives from catalog_name)
dbutils.widgets.text("catalog_name", "vulcan_mdd", "MDD catalog (job passes Vulcan_MDD)")
CAT = dbutils.widgets.get("catalog_name").strip() or "vulcan_mdd"
READER_SP = "`ba632d02-0196-47e3-b1ae-2029aa9da2bc`"  # mdd-deploy-github (bundle SP, reads the snapshots)

from databricks.sdk import WorkspaceClient
w = WorkspaceClient()
WS = w.get_workspace_id()

# target table          system source                        extra WHERE (kept small on purpose)          used by
SNAPSHOTS = {
    "sys_table_metrics":     ("system.storage.table_metrics_history",  None,                                       "v_storage_footprint (exact bytes / file counts)"),
    "sys_billing_usage":     ("system.billing.usage",                  None,                                       "v_file_lifecycle_cost + v_job_cost (actual DBUs)"),
    "sys_list_prices":       ("system.billing.list_prices",            None,                                       "v_file_lifecycle_cost (DBU list prices)"),
    "sys_job_run_timeline":  ("system.lakeflow.job_run_timeline",      "workspace_id = {WS}",                       "v_job_runs (job run telemetry)"),
    "sys_task_run_timeline": ("system.lakeflow.job_task_run_timeline", "workspace_id = {WS}",                       "v_task_runs (task run telemetry)"),
    "sys_query_history":     ("system.query.history",                  "start_time >= date_sub(current_date, 30)",  "v_spark_performance (30-day window)"),
    "sys_audit":             ("system.access.audit",                   "event_time >= date_sub(current_date, 30)",  "v_pii_access_list (30-day window)"),
}

for tgt, (src, where, why) in SNAPSHOTS.items():
    wsql = " WHERE " + where.format(WS=WS) if where else ""
    spark.sql(f"CREATE OR REPLACE TABLE {CAT}.ops.{tgt} AS SELECT *, current_timestamp() AS _snapshot_ts FROM {src}{wsql}")
    n = spark.sql(f"SELECT count(*) FROM {CAT}.ops.{tgt}").collect()[0][0]
    print(f"{CAT}.ops.{tgt}: {n} rows  <-  {src}   ({why})")
    # the ops views are created by the bundle SP, so it must be able to read every snapshot
    spark.sql(f"GRANT SELECT ON TABLE {CAT}.ops.{tgt} TO {READER_SP}")

# Job notifications snapshot from the Jobs REST API (v_notifications reads it)
rows = []
for j in w.jobs.list():
    s = j.settings
    if s is None:
        continue
    name = getattr(s, "name", None) or f"job_{j.job_id}"
    sched = getattr(s, "schedule", None)
    cont  = getattr(s, "continuous", None)
    trig = "scheduled" if sched else ("continuous" if cont else "manual")
    paused = bool((sched and str(getattr(sched, "pause_status", "")) == "PAUSED")
                  or (cont and str(getattr(cont, "pause_status", "")) == "PAUSED"))
    en = getattr(s, "email_notifications", None)
    wf = getattr(s, "webhook_notifications", None)
    emails, wids = set(), set()
    for f in ("on_success", "on_failure", "on_start"):
        if en is not None:
            emails.update(getattr(en, f, None) or [])
        if wf is not None:
            for t in (getattr(wf, f, None) or []):
                if t is not None and getattr(t, "id", None):
                    wids.add(t.id)
    rows.append((name, trig, paused, ", ".join(sorted(emails)), ", ".join(sorted(wids)),
                 "configured" if (emails or wids) else "none"))
schema = ("job_name string, trigger_type string, paused boolean, email_notification_targets string, "
          "webhook_notification_targets string, notification_config_status string")
spark.createDataFrame(rows, schema).write.mode("overwrite").saveAsTable(f"{CAT}.ops.sys_job_notifications")
spark.sql(f"GRANT SELECT ON TABLE {CAT}.ops.sys_job_notifications TO {READER_SP}")
print(f"{CAT}.ops.sys_job_notifications: {len(rows)} jobs (Jobs REST API)")

print("Snapshots refreshed; SELECT granted to mdd-deploy-github.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Operations
# MAGIC * **Schedule:** daily 02:30 UTC (`MDD System Metrics Snapshot Job`) - lands before the 03:00 UTC *MDD Ops Views Refresh Job*.
# MAGIC * **Failure mode:** if this job fails (lost system-table access), the ops views keep building from the last good snapshot - exact data resumes on the next successful run.
# MAGIC * **Ops views over these snapshots** (created once, live on read): `v_job_runs`, `v_task_runs`, `v_spark_performance`, `v_pii_access_list`, `v_job_cost`, `v_notifications`, plus the KPI roll-up `v_ops_kpi_summary`.
# MAGIC * **Adding more system data:** extend `SNAPSHOTS` or the notifications block; the grant loop covers new tables automatically.
