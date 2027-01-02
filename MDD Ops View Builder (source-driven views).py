# Databricks notebook source
# DBTITLE 1,Overview
# MAGIC %md
# MAGIC # Databricks notebook source
# MAGIC # MAGIC %md
# MAGIC # MAGIC # MDD Ops View Builder: source-driven views (freshness, late arrivals, quarantine, rescued)
# MAGIC # MAGIC
# MAGIC # MAGIC **Purpose:** (Re)generates the four source-driven `ops` views — `v_freshness_sla`, `v_late_arrivals`, `v_quarantine_detail`, `v_rescued_data` — from the **active sources in `{catalog}.config.pipeline_configs`**. No source names are hard-coded: onboard a new source (drop its YAML + landing files) and re-running this notebook includes it automatically.
# MAGIC # MAGIC
# MAGIC # MAGIC **Why this exists:** the bundle's `ops_views_capture.json` ships DDL snapshots from the source workspace with hardcoded `src_*` table unions — those can never apply in a client workspace with different sources. This builder replaces them: it is run by the **MDD Ops Views Refresh Job** (daily 03:00 UTC) at setup time and by the smoke test, so the views always exist and always match THIS catalog's actual sources.
# MAGIC # MAGIC
# MAGIC # MAGIC **Guarantees:**
# MAGIC # MAGIC - Existence-guarded: a source's branch appears only once its bronze/silver/quarantine tables exist.
# MAGIC # MAGIC - Never-missing: if no tables exist yet, each view is created as an EMPTY placeholder (correct columns, zero rows) instead of failing — the daily refresh rebuilds it with real branches.
# MAGIC # MAGIC - `catalog_name` parameter (bundle variable; default `mdd_platform`).
# MAGIC # MAGIC
# MAGIC # MAGIC Run cells top-to-bottom. Companion builders: *MDD Ops View Builder (v_storage_footprint)*, *MDD Ops View Builder (v_file_lifecycle_cost)*.

# COMMAND ----------

# DBTITLE 1,Build views from active configs
# Parameters — adjust only these
dbutils.widgets.text("catalog_name", "mdd_platform", "MDD catalog (bundle passes ${var.catalog_name})")
CAT = dbutils.widgets.get("catalog_name").strip() or 'mdd_platform'

# Schema map - conventional layer schema names, overridable per deployment without code
# edits: pass widget `schema_map` (JSON, e.g. {"silver": "s_silver", "audit": "audit2"})
# from bundle/job params. Defaults preserve the original layout. The information_schema
# existence guard and norm() fallbacks below use the map, so renamed schemas are honored
# everywhere. YAML section keys stay semantic and are intentionally untouched.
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
OPS = f'{S_OPS}'

import yaml

# ---- 1) active sources + declared layer targets from the control table ----
def norm(t, schema):
    """Normalize a target_table config value to a 3-part name."""
    parts = t.split('.')
    if len(parts) == 3: return t
    if len(parts) == 2: return f'{CAT}.{parts[0]}.{parts[1]}'
    return f'{CAT}.{schema}.{parts[0]}'

cfgs = []
for r in spark.sql(f"SELECT source_name, config, active FROM {S_CONFIG}.pipeline_configs ORDER BY source_name").collect():
    if not r.active:
        print(f"SKIP (inactive): {r.source_name}")
        continue
    cfg = yaml.safe_load(r.config) or {}
    silver_cfg = cfg.get('silver') or {}
    keys = silver_cfg.get('business_keys') or []
    record_key = (keys[0] if keys else None) or ((cfg.get('columns') or [{}])[0].get('name')) or 'record_key'
    cfgs.append({
        'src': r.source_name,
        'bronze_t': norm((cfg.get('bronze') or {}).get('target_table') or r.source_name, SCHEMAS['bronze']),
        'silver_t': norm(silver_cfg.get('target_table') or r.source_name, SCHEMAS['silver']),
        'quar_t':   norm((cfg.get('quarantine') or {}).get('target_table') or r.source_name, SCHEMAS['quarantine']),
        'record_key': record_key,
    })
print(f"{len(cfgs)} active sources: {[c['src'] for c in cfgs]}")

# ---- 2) existence guard ----
existing = {(r.table_schema, r.table_name) for r in spark.sql(
    f"SELECT table_schema, table_name FROM {CAT}.information_schema.tables WHERE table_schema IN ('{SCHEMAS['bronze']}','{SCHEMAS['silver']}','{SCHEMAS['quarantine']}')"
).collect()}

def exists(t):
    _, sch, tbl = t.split('.')
    return (sch, tbl) in existing

# ---- 3) view factory: never-missing (empty placeholder if no tables exist yet) ----
def placeholder(cols):
    return ("SELECT " + ", ".join(f"cast(NULL AS STRING) AS {c}" for c in cols)
            + "\nWHERE 1=0  -- no layer tables exist yet; the daily refresh rebuilds with real branches")

def apply(view, cols, body, n):
    sql = (f"CREATE OR REPLACE VIEW {OPS}.{view} ({', '.join(cols)})\n"
           f"COMMENT 'CONFIG-DRIVEN: generated from active sources in {S_CONFIG}.pipeline_configs - re-run this builder to include new sources'\n"
           f"AS {body}")
    spark.sql(sql)
    print(f"  CREATED/REPLACED {OPS}.{view} ({n} source branches)")

# ---- 4) v_freshness_sla (needs bronze + silver per source) ----
cols = ['source_name', 'last_bronze_ingest', 'last_silver_merge', 'bronze_age_hours', 'silver_age_hours', 'freshness_status']
br = [f"SELECT '{c['src']}' AS source_name, (SELECT max(_ingest_ts) FROM {c['bronze_t']}) AS last_bronze_ingest, (SELECT max(_merged_ts) FROM {c['silver_t']}) AS last_silver_merge"
      for c in cfgs if exists(c['bronze_t']) and exists(c['silver_t'])]
body = (("WITH base AS (\n" + "\nUNION ALL\n".join(br) + ")\nSELECT source_name, last_bronze_ingest, last_silver_merge, "
        "round((unix_timestamp(current_timestamp())-unix_timestamp(last_bronze_ingest))/3600.0,2) AS bronze_age_hours, "
        "round((unix_timestamp(current_timestamp())-unix_timestamp(last_silver_merge))/3600.0,2) AS silver_age_hours, "
        "CASE WHEN (unix_timestamp(current_timestamp())-unix_timestamp(last_bronze_ingest))/3600.0 < 2 THEN 'fresh' "
        "WHEN (unix_timestamp(current_timestamp())-unix_timestamp(last_bronze_ingest))/3600.0 < 24 THEN 'stale' "
        "ELSE 'critical' END AS freshness_status FROM base") if br else placeholder(cols))
apply('v_freshness_sla', cols, body, len(br))

# ---- 5) v_late_arrivals (needs bronze) ----
cols = ['source_name', 'rows_ingested', 'late_rows', 'avg_arrival_lag_minutes', 'max_arrival_lag_minutes']
br = [f"SELECT '{c['src']}' AS source_name, count(*) AS rows_ingested, "
      "sum(CASE WHEN (unix_timestamp(_ingest_ts)-unix_timestamp(_file_mtime)) > 3600 THEN 1 ELSE 0 END) AS late_rows, "
      "round(avg(unix_timestamp(_ingest_ts)-unix_timestamp(_file_mtime))/60.0, 1) AS avg_arrival_lag_minutes, "
      "round(max(unix_timestamp(_ingest_ts)-unix_timestamp(_file_mtime))/60.0, 1) AS max_arrival_lag_minutes "
      f"FROM {c['bronze_t']} WHERE _file_mtime IS NOT NULL"
      for c in cfgs if exists(c['bronze_t'])]
apply('v_late_arrivals', cols, "\nUNION ALL\n".join(br) if br else placeholder(cols), len(br))

# ---- 6) v_quarantine_detail (needs quarantine; record_key = first business key) ----
cols = ['source_name', 'record_key', 'failed_rule', '_batch_id', '_ingest_ts', '_quarantine_ts', 'quarantine_age_hours']
br = [f"SELECT '{c['src']}' AS source_name, `{c['record_key']}` AS record_key, explode(_failed_rules) AS failed_rule, "
      "_batch_id, _ingest_ts, _quarantine_ts, "
      "round((unix_timestamp(current_timestamp())-unix_timestamp(_quarantine_ts))/3600.0, 2) AS quarantine_age_hours "
      f"FROM {c['quar_t']}"
      for c in cfgs if exists(c['quar_t'])]
apply('v_quarantine_detail', cols, "\nUNION ALL\n".join(br) if br else placeholder(cols), len(br))

# ---- 7) v_rescued_data (needs bronze) ----
cols = ['source_name', 'drift_column', 'source_file', '_ingest_ts', '_file_mtime', '_batch_id']
br = [f"SELECT '{c['src']}' AS source_name, explode(filter(map_keys(m), col -> col != '_file_path')) AS drift_column, "
      "m['_file_path'] AS source_file, _ingest_ts, _file_mtime, _batch_id "
      f"FROM (SELECT from_json(_rescued_data, 'map<string,string>') AS m, _ingest_ts, _file_mtime, _batch_id "
      f"FROM {c['bronze_t']} WHERE _rescued_data IS NOT NULL)"
      for c in cfgs if exists(c['bronze_t'])]
apply('v_rescued_data', cols, "\nUNION ALL\n".join(br) if br else placeholder(cols), len(br))

print("\nsource-driven views rebuild complete")

# COMMAND ----------



# COMMAND ----------

# DBTITLE 1,v_gold_lineage — gold lineage checks (configured silver sources vs UC lineage)
# v_gold_lineage (ops): gold lineage checks — compares the INTENDED silver sources of
# every active gold entity (config.gold_configs.sources) against Unity Catalog's
# OBSERVED lineage (system.access.table_lineage, silver-schema sources, last 30 days).
# One row per (entity, configured source): events count, last lineage event, and
# lineage_status 'ok' (observed) | 'missing' (configured but no lineage in window —
# config drift or the mart is not being built from this source).
# Catalog-parameterized like every view in this builder ({CAT} from the bundle's
# catalog_name variable; lineage full names are lowercased, hence _cat_l).
_cat_l = CAT.lower()
_g_l = SCHEMAS['gold'].lower()
spark.sql(f"""
CREATE OR REPLACE VIEW {OPS}.v_gold_lineage AS
WITH cfg AS (
  SELECT entity, src.table AS src_table, src.alias, src.`join` AS join_expr
  FROM {S_CONFIG}.gold_configs g
  LATERAL VIEW explode(from_json(g.sources, 'array<struct<table:string,alias:string,`join`:array<string>>>')) t AS src
),
lin AS (
  SELECT lower(source_table_full_name) src, lower(target_table_full_name) tgt,
         count(*) events_30d, max(event_time) last_lineage_event
  FROM system.access.table_lineage
  WHERE event_date >= current_date() - INTERVAL 30 DAY AND source_table_schema = '{SCHEMAS['silver']}'
  GROUP BY 1, 2
)
SELECT c.entity,
       concat('{_cat_l}.{_g_l}.', c.entity) AS mart_table,
       lower(concat('{_cat_l}.', c.src_table)) AS configured_source,
       c.alias AS source_alias,
       concat_ws(' AND ', c.join_expr) AS join_condition,
       COALESCE(l.events_30d, 0) AS lineage_events_30d,
       l.last_lineage_event,
       CASE WHEN l.events_30d IS NULL THEN 'missing' ELSE 'ok' END AS lineage_status
FROM cfg c
LEFT JOIN lin l ON l.tgt = concat('{_cat_l}.{_g_l}.', lower(c.entity))
               AND l.src = lower(concat('{_cat_l}.', c.src_table))
""")
print(f"  CREATED/REPLACED {OPS}.v_gold_lineage (configured sources vs UC lineage, 30d)")

