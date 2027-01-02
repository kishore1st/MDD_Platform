# Databricks notebook source
# DBTITLE 1,MDD On-Demand Runbook
# MAGIC %md
# MAGIC # MDD On-Demand Runbook
# MAGIC Single-source operations, triggered on demand (no schedule). Parameters: **source_name** (required), **mode** (`dry` default | `load` | `backfill` | `restore` | `rebuild` | `retire`), **restore_layers** (`silver` | `silver+history`), **restore_ts** (UTC 'YYYY-MM-DD HH:MM:SS'), **confirm** (must be `true` for the destructive restore/rebuild/retire modes). `load` delegates to the framework notebook with `source_name` (SCD1/SCD2 follows the source's YAML `merge_strategy`). `restore` rolls back via Delta time travel and realigns the silver watermark. `rebuild` drops tables + checkpoint + watermark and reprocesses from source files. `retire` drops the source's bronze/silver/quarantine(+history) tables, its checkpoint dir and watermark row, deactivates its pipeline_configs row, and reprocesses NOTHING (rebuild minus the re-ingest) - works for already-deactivated sources; landing files and audit history (run_log/dq_metrics) are kept.

# COMMAND ----------

# DBTITLE 1,Runbook — validate, then dry/load/restore/rebuild
import datetime, json
from pyspark.sql import functions as F

# Catalog: bundle variable (runbook job passes catalog_name; default mdd_platform)
dbutils.widgets.text("catalog_name", "mdd_platform", "MDD catalog (bundle passes ${var.catalog_name})")
CAT = dbutils.widgets.get("catalog_name").strip() or "mdd_platform"

# Schema map - conventional layer schema names, overridable per deployment without code
# edits: pass widget `schema_map` (JSON, e.g. {"silver": "s_silver", "audit": "audit2"})
# from bundle/job params. Defaults preserve the original layout. run_log `layer` values,
# YAML section keys (bronze:/silver:) and dropdown/plan labels stay semantic and are
# intentionally untouched by this map (physical data-layer SCHEMA names only).
import json as _sj
try:
    dbutils.widgets.text("schema_map", "{}", "Schema-name overrides JSON")
except Exception:
    pass
SCHEMAS = {"bronze": "bronze", "silver": "silver", "gold": "gold", "audit": "audit",
           "config": "config", "quarantine": "quarantine", "ops": "ops", "landing": "landing"}
try:
    SCHEMAS.update({k: str(v).strip() for k, v in (_sj.loads(dbutils.widgets.get("schema_map") or "{}")).items() if str(v).strip()})
except Exception as _se:
    print(f"schema_map widget ignored: {str(_se)[:120]}")
S_BRONZE, S_SILVER, S_GOLD = f"{CAT}.{SCHEMAS['bronze']}", f"{CAT}.{SCHEMAS['silver']}", f"{CAT}.{SCHEMAS['gold']}"
S_AUDIT, S_CONFIG, S_QUAR, S_OPS = f"{CAT}.{SCHEMAS['audit']}", f"{CAT}.{SCHEMAS['config']}", f"{CAT}.{SCHEMAS['quarantine']}", f"{CAT}.{SCHEMAS['ops']}"
# Framework runs are invoked via the orchestration JOB (run_framework below):
# a nested notebook run from job context hits REQUEST_LIMIT_EXCEEDED (single-run limit).
CKPT_VOL = f"/Volumes/{CAT}/{SCHEMAS['config']}/checkpoints"

dbutils.widgets.text("source_name", "", "REQUIRED: source to process (e.g. src_002_orders)")
dbutils.widgets.dropdown("mode", "dry", ["dry", "load", "backfill", "restore", "rebuild", "retire"], "Runbook mode")
dbutils.widgets.dropdown("restore_layers", "silver+history", ["silver", "silver+history"], "restore: layers to roll back")
dbutils.widgets.text("restore_ts", "", "restore: UTC timestamp 'YYYY-MM-DD HH:MM:SS'")
dbutils.widgets.text("confirm", "false", "must be 'true' for restore/rebuild (destructive)")

SRC = dbutils.widgets.get("source_name").strip()
MODE = dbutils.widgets.get("mode")
LAYERS = dbutils.widgets.get("restore_layers")
RTS = dbutils.widgets.get("restore_ts").strip()
CONFIRM = dbutils.widgets.get("confirm").strip().lower() == "true"

def _q(s): return "'" + str(s).replace("'", "''") + "'"
spark.sql(f"""CREATE TABLE IF NOT EXISTS {S_AUDIT}.run_log (
  run_id STRING, source_name STRING, layer STRING, status STRING, rows_read BIGINT,
  rows_written BIGINT, rows_rescued BIGINT, rows_quarantined BIGINT, rows_merged BIGINT,
  error_message STRING, start_ts TIMESTAMP, end_ts TIMESTAMP, file_name STRING)""")

def log_runbook(src, status, msg):
    run_id = "runbook_" + datetime.datetime.now().strftime("%Y%m%d%H%M%S")
    # explicit column list (never positional VALUES): run_log gained file_name with the
    # framework's per-file grain, and positional inserts broke with arity mismatch
    spark.sql(f"""INSERT INTO {S_AUDIT}.run_log
      (run_id, source_name, layer, status, rows_read, rows_written, rows_rescued,
       rows_quarantined, rows_merged, error_message, start_ts, end_ts, file_name)
      VALUES ('{run_id}', '{src}', 'runbook', '{status}', NULL, NULL, NULL, NULL, NULL,
       {('NULL' if msg is None else _q(msg))}, current_timestamp(), current_timestamp(), NULL)""")

import time  # noqa: F401  (kept: useful for ad-hoc debugging additions)
from databricks.sdk import WorkspaceClient

def find_job_id(name_sub):
    for j in WorkspaceClient().jobs.list():
        if name_sub.lower() in (j.settings.name or "").lower():
            return j.job_id
    return None

def run_framework(params):
    """Trigger the framework via the MDD Pipeline Orchestration JOB and return the
    submitted run id (fire-and-forget - it does NOT wait for completion).

    Why not dbutils.notebook.run: a nested notebook run from this job context fails
    with REQUEST_LIMIT_EXCEEDED (single active run). Why not wait: this workspace
    admits ~1 concurrent active job run - a runbook run polling for the triggered
    run would hold the very slot that run needs, so it would only start after this
    runbook run exits (guaranteed timeout). The orchestration job has queueing
    enabled: the triggered run queues and executes as soon as capacity frees
    (usually right after this runbook run finishes). run-now notebook_params
    override the task's base_parameters for that run only (source_name filters
    to one source; backfill_transforms=true recomputes transformations for
    existing silver rows). Progress/outcome: audit.run_log rows + Ops Dashboard."""
    jid = find_job_id("MDD Pipeline Orchestration")
    if not jid:
        raise RuntimeError("orchestration job not found by name 'MDD Pipeline Orchestration'")
    run = WorkspaceClient().jobs.run_now(jid, notebook_params=params)
    print(f"framework triggered: orchestration job run {run.run_id} (params: {params})")
    return run.run_id

def run_config_loader():
    """Trigger the MDD Config Loader JOB (fire-and-forget, same single-slot logic
    as run_framework). It queues behind any active run - e.g. after a rebuild, the
    orchestration rebuild runs first and this catchup loader applies PII masks
    to the recreated tables right after (order preserved by queue admission)."""
    jid = find_job_id("MDD Config Loader Job")
    if not jid:
        raise RuntimeError("config loader job not found by name 'MDD Config Loader Job'")
    run = WorkspaceClient().jobs.run_now(jid, notebook_params={"catalog_name": CAT})
    print(f"config loader triggered: job run {run.run_id}")
    return run.run_id

# --- validate source (fail fast on typos/inactive) ---
if not SRC:
    raise ValueError("source_name parameter is required")
# retire reaches inactive sources too (that is its whole point) - the active filter
# is skipped for it, but the source row must still exist
cfg_rows = spark.sql(f"""SELECT config FROM {S_CONFIG}.pipeline_configs
    WHERE source_name = '{SRC.replace("'", "''")}'{' AND active = true' if MODE != 'retire' else ''}""").collect()
if not cfg_rows:
    raise ValueError(f"source '{SRC}' not found{' or inactive' if MODE != 'retire' else ''} in {S_CONFIG}.pipeline_configs")
cfg = json.loads(cfg_rows[0]["config"])
s_cfg = cfg.get("silver") or {}
strategy = (s_cfg.get("merge_strategy") or cfg.get("merge_strategy") or "scd1").lower()
silver_tbl = s_cfg.get("target_table", f"{S_SILVER}.{SRC}")
bronze_tbl = (cfg.get("bronze") or {}).get("target_table", f"{S_BRONZE}.{SRC}")
hist_tbl = ((s_cfg.get("scd2") or {}).get("target_table") or f"{silver_tbl}_history")

wm_row = spark.sql(f"""SELECT max(last_processed_ingest_ts) w FROM {S_AUDIT}.silver_watermarks
    WHERE source_name = '{SRC}'""").collect()[0]["w"]
wm = wm_row if wm_row else datetime.datetime(1900, 1, 1)
pending = (spark.table(bronze_tbl).where(F.col("_ingest_ts") > F.lit(wm)).count()
           if spark.catalog.tableExists(bronze_tbl) else None)  # None = new source, bronze not created yet

print(f"source: {SRC}")
print(f"merge_strategy: {strategy}")
print(f"targets: bronze={bronze_tbl} silver={silver_tbl}" + (f" history={hist_tbl}" if strategy in ("scd2", "scd1+scd2") else ""))
print(f"watermark: {wm} | bronze rows pending past watermark: {pending}")
print(f"mode: {MODE}" + (f" | layers: {LAYERS} | restore_ts: '{RTS}'" if MODE == "restore" else ""))

if MODE == "dry":
    print("\nDRY RUN complete - no changes made.")
    print("Next: mode=load (safe, incremental) or mode=restore|rebuild with confirm=true.")
elif MODE == "load":
    print(f"\nLOAD: running framework for {SRC} only (strategy follows YAML)...")
    rid = run_framework({"source_name": SRC, "catalog_name": CAT})
    log_runbook(SRC, "success", f"on-demand load triggered: orchestration run {rid} (outcome in audit.run_log / Ops Dashboard)")
elif MODE == "restore":
    if not CONFIRM:
        raise ValueError("restore is destructive: set confirm=true (inspect first with mode=dry)")
    if not RTS:
        raise ValueError("restore_ts required: 'YYYY-MM-DD HH:MM:SS' (UTC)")
    layers = [silver_tbl]
    if LAYERS == "silver+history" and strategy in ("scd2", "scd1+scd2"):
        layers.append(hist_tbl)
    for t in layers:
        n_ver = spark.sql(f"DESCRIBE HISTORY {t}").count()
        print(f"{t}: {n_ver} versions available; RESTORE TO TIMESTAMP AS OF '{RTS}'")
        spark.sql(f"RESTORE TABLE {t} TO TIMESTAMP AS OF '{RTS}'")
    # realign watermark to the restored state so the next incremental run continues from there
    restored_max = spark.table(silver_tbl).agg(F.max("_ingest_ts")).collect()[0][0]
    spark.sql(f"""MERGE INTO {S_AUDIT}.silver_watermarks t
      USING (SELECT '{SRC}' s, timestamp'{restored_max}' w) u ON t.source_name = u.s
      WHEN MATCHED THEN UPDATE SET last_processed_ingest_ts = u.w
      WHEN NOT MATCHED THEN INSERT (source_name, last_processed_ingest_ts) VALUES (u.s, u.w)""")
    print(f"watermark realigned to {restored_max} (restored silver max _ingest_ts)")
    log_runbook(SRC, "success", f"restore {LAYERS} to '{RTS}', watermark realigned to {restored_max}")
elif MODE == "rebuild":
    if not CONFIRM:
        raise ValueError("rebuild is destructive: set confirm=true")
    drops = [silver_tbl, f"{S_QUAR}.{SRC}"]
    if strategy in ("scd2", "scd1+scd2"):
        drops.append(hist_tbl)
    drops.append(bronze_tbl)
    for t in drops:
        spark.sql(f"DROP TABLE IF EXISTS {t}")
    dbutils.fs.rm(f"{CKPT_VOL}/{SRC}", True)
    spark.sql(f"DELETE FROM {S_AUDIT}.silver_watermarks WHERE source_name = '{SRC}'")
    print("dropped tables + checkpoint + watermark; running framework for full rebuild...")
    rid = run_framework({"source_name": SRC, "catalog_name": CAT})
    # PII catchup: masks/tags died with the dropped tables — re-run the config loader so PII
    # governance is re-applied to the rebuilt tables (previously required a manual loader run).
    print("re-applying PII governance (config loader)...")
    lrid = run_config_loader()
    log_runbook(SRC, "success", f"full rebuild triggered: orchestration run {rid} + PII catchup run {lrid} (outcome in audit.run_log / Ops Dashboard)")
elif MODE == "retire":
    # retire: drop this source's physical tables + checkpoint + watermark row and
    # deactivate its config - WITHOUT reprocessing (rebuild minus the re-ingest).
    # Audit history (run_log, dq_metrics) and landing files are kept.
    if not CONFIRM:
        raise ValueError("retire is destructive: set confirm=true (inspect first with mode=dry)")
    drops = [silver_tbl, f"{S_QUAR}.{SRC}"]
    if strategy in ("scd2", "scd1+scd2"):
        drops.append(hist_tbl)
    drops.append(bronze_tbl)
    dropped = [t for t in drops if spark.catalog.tableExists(t)]
    for t in drops:
        spark.sql(f"DROP TABLE IF EXISTS {t}")
    try:
        dbutils.fs.rm(f"{CKPT_VOL}/{SRC}", True)
        ckpt = "removed"
    except Exception:
        ckpt = "none found"
    spark.sql(f"DELETE FROM {S_AUDIT}.silver_watermarks WHERE source_name = '{SRC}'")
    spark.sql(f"UPDATE {S_CONFIG}.pipeline_configs SET active = false WHERE source_name = '{SRC}'")
    log_runbook(SRC, "success",
                f"retired: dropped {dropped}, checkpoint {ckpt}, watermark row deleted, "
                f"config deactivated (landing files + audit history kept)")
elif MODE == "backfill":
    # backfill: recompute silver transformation columns for EXISTING rows from the
    # source fields already stored in silver (the incremental watermark never
    # revisits them after a config change). Idempotent; adds missing transformation
    # columns first; _row_hash untouched; covers SCD2 history when present.
    print(f"\nBACKFILL: recomputing silver transformations for {SRC} from existing silver source fields...")
    rid = run_framework({"source_name": SRC, "catalog_name": CAT, "backfill_transforms": "true"})
    log_runbook(SRC, "success", f"transformation backfill triggered: orchestration run {rid} (outcome in audit.run_log / Ops Dashboard)")
else:
    raise ValueError(f"unknown mode {MODE}")