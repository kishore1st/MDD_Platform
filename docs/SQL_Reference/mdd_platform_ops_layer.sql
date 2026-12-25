-- ============================================================================
-- MDD Platform — Ops layer (catalog mdd_platform, schema ops)
-- Portable DDL bundle generated 2026-11-02 from workspace
-- dbc-16f873ab-edf2.cloud.databricks.com (o=4160105711209837)
-- UPDATE 2026-12-25: + audit.header_mismatches + ops.v_header_mismatches (23rd ops
--   view — CSV header-contract rejection forensics)
--
-- PURPOSE: recreate the ops view layer that powers the dashboard
--          "MDD Platform — Ops Dashboard" (which queries ONLY these views).
--
-- RE-USE IN ANOTHER WORKSPACE:
--   1. Catalog name: statements are fully qualified (mdd_platform.<schema>)
--      and additionally USE CATALOG mdd_platform is set below. If the target
--      uses a different catalog, search & replace 'mdd_platform' throughout
--      this file before running.
--   2. Dependencies that must exist first (or be renamed the same way):
--        - config.pipeline_configs + audit.run_log / dq_metrics /
--          silver_watermarks (dependency DDL included in Section A —
--          recreate empty; the hourly orchestration job populates them)
--        - bronze.<source> / silver.<source> / quarantine.<source> tables
--          (created by the "MDD Metadata-Driven Pipeline Framework" notebook)
--        - Landing volume /Volumes/mdd_platform/landing/source_files/<source>/
--          (used by the costing views via read_files)
--        - system.billing.usage, system.storage.table_metrics_history,
--          system.access.audit (system tables — exist in every workspace)
--   3. Union-pattern views are generated over the ACTIVE sources in
--      config.pipeline_configs. After adding sources in the target
--      workspace, regenerate this layer by re-running:
--          - "MDD Metadata-Driven Pipeline Framework" notebook (ops views)
--          - "MDD Ops Costing Views" notebook (costing views)
--   4. Costing model notes (also in view comments): cost basis flips from
--      'estimated' (1 DBU/active-hour x $0.35) to 'billing_usage' once
--      system.billing.usage lands (~1 day lag). Storage is exact once daily
--      system.storage snapshots include the tables.
--   5. Metric views (Section C) contain $$-quoted YAML and need a warehouse.
-- ============================================================================

-- Section 0: catalog & schemas
CREATE CATALOG IF NOT EXISTS mdd_platform;
CREATE SCHEMA IF NOT EXISTS mdd_platform.config;
CREATE SCHEMA IF NOT EXISTS mdd_platform.audit;
CREATE SCHEMA IF NOT EXISTS mdd_platform.ops;
USE CATALOG mdd_platform;

-- ==========================================================================
-- Section A: dependency tables (config & audit) — recreate empty; the
-- hourly orchestration job (MDD Pipeline Orchestration Job) populates them.
-- Drop them first if the target workspace already has data to preserve.
-- ==========================================================================

-- ---------- mdd_platform.config.pipeline_configs ----------
CREATE TABLE mdd_platform.config.pipeline_configs (
  source_name STRING COLLATE UTF8_BINARY,
  config STRING COLLATE UTF8_BINARY,
  business_keys STRING COLLATE UTF8_BINARY,
  pii_columns STRING COLLATE UTF8_BINARY,
  quality_rules STRING COLLATE UTF8_BINARY,
  file_path STRING COLLATE UTF8_BINARY,
  active BOOLEAN,
  last_loaded_ts TIMESTAMP)
USING delta
DEFAULT COLLATION UTF8_BINARY
CLUSTER BY AUTO
TBLPROPERTIES (
  'delta.checkpointPolicy' = 'v2',
  'delta.enableDeletionVectors' = 'true',
  'delta.enableRowTracking' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.feature.rowTracking' = 'supported',
  'delta.feature.v2Checkpoint' = 'supported',
  'delta.parquet.compression.codec' = 'zstd',
  'delta.parquet.format.version' = '2.12.0',
  'delta.parquet.format.version.afe.internal' = '2.12.0')
;

-- ---------- mdd_platform.audit.dq_metrics ----------
CREATE TABLE mdd_platform.audit.dq_metrics (
  run_id STRING COLLATE UTF8_BINARY,
  source_name STRING COLLATE UTF8_BINARY,
  rule_name STRING COLLATE UTF8_BINARY,
  passed_rows BIGINT,
  failed_rows BIGINT,
  run_ts TIMESTAMP)
USING delta
DEFAULT COLLATION UTF8_BINARY
CLUSTER BY AUTO
TBLPROPERTIES (
  'delta.checkpointPolicy' = 'v2',
  'delta.enableDeletionVectors' = 'true',
  'delta.enableRowTracking' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.feature.rowTracking' = 'supported',
  'delta.feature.v2Checkpoint' = 'supported',
  'delta.parquet.compression.codec' = 'zstd',
  'delta.parquet.format.version' = '2.12.0',
  'delta.parquet.format.version.afe.internal' = '2.12.0')
;

-- ---------- mdd_platform.audit.run_log ----------
CREATE TABLE mdd_platform.audit.run_log (
  run_id STRING COLLATE UTF8_BINARY,
  source_name STRING COLLATE UTF8_BINARY,
  layer STRING COLLATE UTF8_BINARY,
  status STRING COLLATE UTF8_BINARY,
  rows_read BIGINT,
  rows_written BIGINT,
  rows_rescued BIGINT,
  rows_quarantined BIGINT,
  rows_merged BIGINT,
  error_message STRING COLLATE UTF8_BINARY,
  start_ts TIMESTAMP,
  end_ts TIMESTAMP)
USING delta
DEFAULT COLLATION UTF8_BINARY
CLUSTER BY AUTO
TBLPROPERTIES (
  'delta.checkpointPolicy' = 'v2',
  'delta.enableDeletionVectors' = 'true',
  'delta.enableRowTracking' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.feature.rowTracking' = 'supported',
  'delta.feature.v2Checkpoint' = 'supported',
  'delta.parquet.compression.codec' = 'zstd',
  'delta.parquet.format.version' = '2.12.0',
  'delta.parquet.format.version.afe.internal' = '2.12.0')
;

-- ---------- mdd_platform.audit.silver_watermarks ----------
CREATE TABLE mdd_platform.audit.silver_watermarks (
  source_name STRING COLLATE UTF8_BINARY,
  last_processed_ingest_ts TIMESTAMP)
USING delta
DEFAULT COLLATION UTF8_BINARY
CLUSTER BY AUTO
TBLPROPERTIES (
  'delta.checkpointPolicy' = 'v2',
  'delta.enableDeletionVectors' = 'true',
  'delta.enableRowTracking' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.feature.rowTracking' = 'supported',
  'delta.feature.v2Checkpoint' = 'supported',
  'delta.parquet.compression.codec' = 'zstd',
  'delta.parquet.format.version' = '2.12.0',
  'delta.parquet.format.version.afe.internal' = '2.12.0')
;

-- ---------- mdd_platform.audit.header_mismatches ----------
-- (header-contract rejection forensics; written best-effort by the framework's
--  CSV pre-parse guard — CREATE TABLE IF NOT EXISTS on first rejection)
CREATE TABLE mdd_platform.audit.header_mismatches (
  run_id STRING COLLATE UTF8_BINARY,
  source_name STRING COLLATE UTF8_BINARY,
  file_name STRING COLLATE UTF8_BINARY,
  file_header STRING COLLATE UTF8_BINARY,
  matched_columns STRING COLLATE UTF8_BINARY,
  contract_columns STRING COLLATE UTF8_BINARY,
  match_pct DOUBLE,
  threshold_pct DOUBLE,
  rejected_ts TIMESTAMP)
USING delta
DEFAULT COLLATION UTF8_BINARY
CLUSTER BY AUTO
TBLPROPERTIES (
  'delta.checkpointPolicy' = 'v2',
  'delta.enableDeletionVectors' = 'true',
  'delta.enableRowTracking' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.feature.rowTracking' = 'supported',
  'delta.feature.v2Checkpoint' = 'supported',
  'delta.parquet.compression.codec' = 'zstd',
  'delta.parquet.format.version' = '2.12.0',
  'delta.parquet.format.version.afe.internal' = '2.12.0')
;

-- ==========================================================================
-- Section B: ops views (dependency-ordered; referenced views come first)
-- ==========================================================================

-- ---------- mdd_platform.ops.v_dq_failures_detail ----------
  depends on: -
CREATE OR REPLACE VIEW mdd_platform.ops.v_dq_failures_detail (
  run_id,
  source_name,
  rule_name,
  passed_rows,
  failed_rows,
  run_ts)
DEFAULT COLLATION UTF8_BINARY
WITH SCHEMA COMPENSATION
AS SELECT run_id, source_name, rule_name, passed_rows, failed_rows, run_ts
FROM mdd_platform.audit.dq_metrics WHERE failed_rows > 0
;

-- ---------- mdd_platform.ops.v_dq_rule_metrics ----------
  depends on: -
CREATE OR REPLACE VIEW mdd_platform.ops.v_dq_rule_metrics (
  source_name,
  rule_name,
  passed_rows,
  failed_rows,
  failure_rate_pct,
  last_evaluated_ts,
  rule_status)
DEFAULT COLLATION UTF8_BINARY
WITH SCHEMA COMPENSATION
AS SELECT source_name, rule_name, sum(passed_rows) AS passed_rows, sum(failed_rows) AS failed_rows,
  round(100.0*sum(failed_rows)/greatest(sum(passed_rows)+sum(failed_rows),1), 2) AS failure_rate_pct,
  max(run_ts) AS last_evaluated_ts,
  CASE WHEN sum(failed_rows) > 0 THEN 'failing' ELSE 'passing' END AS rule_status
FROM mdd_platform.audit.dq_metrics GROUP BY 1,2
;

-- ---------- mdd_platform.ops.v_freshness_sla ----------
  depends on: -
CREATE OR REPLACE VIEW mdd_platform.ops.v_freshness_sla (
  source_name,
  last_bronze_ingest,
  last_silver_merge,
  bronze_age_hours,
  silver_age_hours,
  freshness_status)
DEFAULT COLLATION UTF8_BINARY
WITH SCHEMA COMPENSATION
AS WITH base AS (SELECT 'src_001_customers' AS source_name, (SELECT max(_ingest_ts) FROM mdd_platform.bronze.src_001_customers) AS last_bronze_ingest, (SELECT max(_merged_ts) FROM mdd_platform.silver.src_001_customers) AS last_silver_merge UNION ALL SELECT 'src_002_orders' AS source_name, (SELECT max(_ingest_ts) FROM mdd_platform.bronze.src_002_orders) AS last_bronze_ingest, (SELECT max(_merged_ts) FROM mdd_platform.silver.src_002_orders) AS last_silver_merge UNION ALL SELECT 'src_003_payments' AS source_name, (SELECT max(_ingest_ts) FROM mdd_platform.bronze.src_003_payments) AS last_bronze_ingest, (SELECT max(_merged_ts) FROM mdd_platform.silver.src_003_payments) AS last_silver_merge UNION ALL SELECT 'src_004_employees' AS source_name, (SELECT max(_ingest_ts) FROM mdd_platform.bronze.src_004_employees) AS last_bronze_ingest, (SELECT max(_merged_ts) FROM mdd_platform.silver.src_004_employees) AS last_silver_merge UNION ALL SELECT 'src_005_products' AS source_name, (SELECT max(_ingest_ts) FROM mdd_platform.bronze.src_005_products) AS last_bronze_ingest, (SELECT max(_merged_ts) FROM mdd_platform.silver.src_005_products) AS last_silver_merge UNION ALL SELECT 'src_006_customers' AS source_name, (SELECT max(_ingest_ts) FROM mdd_platform.bronze.src_006_customers) AS last_bronze_ingest, (SELECT max(_merged_ts) FROM mdd_platform.silver.src_006_customers) AS last_silver_merge UNION ALL SELECT 'src_007_orders' AS source_name, (SELECT max(_ingest_ts) FROM mdd_platform.bronze.src_007_orders) AS last_bronze_ingest, (SELECT max(_merged_ts) FROM mdd_platform.silver.src_007_orders) AS last_silver_merge UNION ALL SELECT 'src_008_payments' AS source_name, (SELECT max(_ingest_ts) FROM mdd_platform.bronze.src_008_payments) AS last_bronze_ingest, (SELECT max(_merged_ts) FROM mdd_platform.silver.src_008_payments) AS last_silver_merge UNION ALL SELECT 'src_009_employees' AS source_name, (SELECT max(_ingest_ts) FROM mdd_platform.bronze.src_009_employees) AS last_bronze_ingest, (SELECT max(_merged_ts) FROM mdd_platform.silver.src_009_employees) AS last_silver_merge UNION ALL SELECT 'src_010_products' AS source_name, (SELECT max(_ingest_ts) FROM mdd_platform.bronze.src_010_products) AS last_bronze_ingest, (SELECT max(_merged_ts) FROM mdd_platform.silver.src_010_products) AS last_silver_merge)
SELECT source_name, last_bronze_ingest, last_silver_merge,
  round((unix_timestamp(current_timestamp())-unix_timestamp(last_bronze_ingest))/3600.0,2) AS bronze_age_hours,
  round((unix_timestamp(current_timestamp())-unix_timestamp(last_silver_merge))/3600.0,2) AS silver_age_hours,
  CASE WHEN (unix_timestamp(current_timestamp())-unix_timestamp(last_bronze_ingest))/3600.0 < 2 THEN 'fresh'
       WHEN (unix_timestamp(current_timestamp())-unix_timestamp(last_bronze_ingest))/3600.0 < 24 THEN 'stale'
       ELSE 'critical' END AS freshness_status
FROM base
;

-- ---------- mdd_platform.ops.v_header_mismatches ----------
  depends on: mdd_platform.audit.header_mismatches
CREATE OR REPLACE VIEW mdd_platform.ops.v_header_mismatches (
  run_id,
  source_name,
  file_name,
  file_header,
  matched_columns,
  contract_columns,
  match_pct,
  threshold_pct,
  rejected_ts)
DEFAULT COLLATION UTF8_BINARY
WITH SCHEMA COMPENSATION
AS SELECT run_id, source_name, file_name, file_header, matched_columns, contract_columns, match_pct, threshold_pct, rejected_ts
FROM mdd_platform.audit.header_mismatches
;

-- ---------- mdd_platform.ops.v_job_cost ----------
  depends on: -
CREATE OR REPLACE VIEW mdd_platform.ops.v_job_cost (
  usage_date COMMENT 'Date of the usage record, this field can be used for faster aggregation by date',
  sku_name COMMENT 'Name of the SKU',
  usage_type COMMENT 'The type of usage attributed to the product or workload for billing purposes. Possible values are COMPUTE_TIME, STORAGE_SPACE, NETWORK_BYTES, NETWORK_BANDWIDTH, API_CALLS, TOKEN, or GPU_TIME.',
  dbus COMMENT 'Number of units consumed for this record.',
  job_id,
  job_run_id,
  job_name)
DEFAULT COLLATION UTF8_BINARY
WITH SCHEMA COMPENSATION
AS SELECT usage_date, sku_name, usage_type, usage_quantity AS dbus,
  usage_metadata.job_id, usage_metadata.job_run_id, usage_metadata.job_name
FROM system.billing.usage
WHERE cast(usage_metadata as string) LIKE '%433265226360788%' OR usage_metadata.job_id = 433265226360788
;

-- ---------- mdd_platform.ops.v_job_runs ----------
  depends on: -
CREATE OR REPLACE VIEW mdd_platform.ops.v_job_runs (
  run_id COMMENT 'The ID of the job run.',
  trigger_type COMMENT 'The type of trigger that can fire a run. For possible values, see [Trigger type values](https://docs.databricks.com/en/admin/system-tables/jobs.html#trigger)',
  result_state COMMENT 'The outcome of the job run. For possible values, see [Result state values](https://docs.databricks.com/en/admin/system-tables/jobs.html#result).',
  termination_type COMMENT 'The type of termination for the job run. **Not populated for rows emitted before late November 2025**',
  termination_code COMMENT 'The termination code of the job run. For possible values, see [Termination code values](https://docs.databricks.com/en/admin/system-tables/jobs.html#termination). **Not populated for rows emitted before late August 2024.**',
  period_start_time COMMENT 'The start time for the run or for the time period. Timezone information is recorded at the end of the value with +00:00 representing UTC.',
  period_end_time COMMENT 'The end time for the run or for the time period. Timezone information is recorded at the end of the value with +00:00 representing UTC.',
  setup_duration_seconds COMMENT 'The duration of the setup phase for the job run in seconds. **Not populated for rows emitted before late November 2025**',
  queue_duration_seconds COMMENT 'The duration spent in the queue for the job run in seconds. **Not populated for rows emitted before late November 2025**',
  run_duration_seconds COMMENT 'The total duration of the job run in seconds. **Not populated for rows emitted before late November 2025**',
  cleanup_duration_seconds COMMENT 'The duration of the cleanup phase for the job run in seconds. **Not populated for rows emitted before late November 2025**',
  execution_duration_seconds COMMENT 'The duration of the execution phase for the job run in seconds. **Not populated for rows emitted before late November 2025**',
  run_origin,
  execution_delay_seconds COMMENT 'The duration spent in the queue for the job run in seconds. **Not populated for rows emitted before late November 2025**',
  delay_status)
DEFAULT COLLATION UTF8_BINARY
WITH SCHEMA COMPENSATION
AS SELECT run_id, trigger_type, result_state, termination_type, termination_code,
  period_start_time, period_end_time, setup_duration_seconds, queue_duration_seconds,
  run_duration_seconds, cleanup_duration_seconds, execution_duration_seconds,
  CASE WHEN trigger_type='PERIODIC' THEN 'scheduled' ELSE 'manual' END AS run_origin,
  queue_duration_seconds AS execution_delay_seconds,
  CASE WHEN queue_duration_seconds > 60 THEN 'delayed' ELSE 'on_time' END AS delay_status
FROM system.lakeflow.job_run_timeline WHERE job_id = 433265226360788
;

-- ---------- mdd_platform.ops.v_late_arrivals ----------
  depends on: -
CREATE OR REPLACE VIEW mdd_platform.ops.v_late_arrivals (
  source_name,
  rows_ingested,
  late_rows,
  avg_arrival_lag_minutes,
  max_arrival_lag_minutes)
DEFAULT COLLATION UTF8_BINARY
WITH SCHEMA COMPENSATION
AS SELECT 'src_001_customers' AS source_name, count(*) AS rows_ingested,
      sum(CASE WHEN (unix_timestamp(_ingest_ts)-unix_timestamp(_file_mtime)) > 3600 THEN 1 ELSE 0 END) AS late_rows,
      round(avg(unix_timestamp(_ingest_ts)-unix_timestamp(_file_mtime))/60.0, 1) AS avg_arrival_lag_minutes,
      round(max(unix_timestamp(_ingest_ts)-unix_timestamp(_file_mtime))/60.0, 1) AS max_arrival_lag_minutes
    FROM mdd_platform.bronze.src_001_customers WHERE _file_mtime IS NOT NULL UNION ALL SELECT 'src_002_orders' AS source_name, count(*) AS rows_ingested,
      sum(CASE WHEN (unix_timestamp(_ingest_ts)-unix_timestamp(_file_mtime)) > 3600 THEN 1 ELSE 0 END) AS late_rows,
      round(avg(unix_timestamp(_ingest_ts)-unix_timestamp(_file_mtime))/60.0, 1) AS avg_arrival_lag_minutes,
      round(max(unix_timestamp(_ingest_ts)-unix_timestamp(_file_mtime))/60.0, 1) AS max_arrival_lag_minutes
    FROM mdd_platform.bronze.src_002_orders WHERE _file_mtime IS NOT NULL UNION ALL SELECT 'src_003_payments' AS source_name, count(*) AS rows_ingested,
      sum(CASE WHEN (unix_timestamp(_ingest_ts)-unix_timestamp(_file_mtime)) > 3600 THEN 1 ELSE 0 END) AS late_rows,
      round(avg(unix_timestamp(_ingest_ts)-unix_timestamp(_file_mtime))/60.0, 1) AS avg_arrival_lag_minutes,
      round(max(unix_timestamp(_ingest_ts)-unix_timestamp(_file_mtime))/60.0, 1) AS max_arrival_lag_minutes
    FROM mdd_platform.bronze.src_003_payments WHERE _file_mtime IS NOT NULL UNION ALL SELECT 'src_004_employees' AS source_name, count(*) AS rows_ingested,
      sum(CASE WHEN (unix_timestamp(_ingest_ts)-unix_timestamp(_file_mtime)) > 3600 THEN 1 ELSE 0 END) AS late_rows,
      round(avg(unix_timestamp(_ingest_ts)-unix_timestamp(_file_mtime))/60.0, 1) AS avg_arrival_lag_minutes,
      round(max(unix_timestamp(_ingest_ts)-unix_timestamp(_file_mtime))/60.0, 1) AS max_arrival_lag_minutes
    FROM mdd_platform.bronze.src_004_employees WHERE _file_mtime IS NOT NULL UNION ALL SELECT 'src_005_products' AS source_name, count(*) AS rows_ingested,
      sum(CASE WHEN (unix_timestamp(_ingest_ts)-unix_timestamp(_file_mtime)) > 3600 THEN 1 ELSE 0 END) AS late_rows,
      round(avg(unix_timestamp(_ingest_ts)-unix_timestamp(_file_mtime))/60.0, 1) AS avg_arrival_lag_minutes,
      round(max(unix_timestamp(_ingest_ts)-unix_timestamp(_file_mtime))/60.0, 1) AS max_arrival_lag_minutes
    FROM mdd_platform.bronze.src_005_products WHERE _file_mtime IS NOT NULL UNION ALL SELECT 'src_006_customers' AS source_name, count(*) AS rows_ingested,
      sum(CASE WHEN (unix_timestamp(_ingest_ts)-unix_timestamp(_file_mtime)) > 3600 THEN 1 ELSE 0 END) AS late_rows,
      round(avg(unix_timestamp(_ingest_ts)-unix_timestamp(_file_mtime))/60.0, 1) AS avg_arrival_lag_minutes,
      round(max(unix_timestamp(_ingest_ts)-unix_timestamp(_file_mtime))/60.0, 1) AS max_arrival_lag_minutes
    FROM mdd_platform.bronze.src_006_customers WHERE _file_mtime IS NOT NULL UNION ALL SELECT 'src_007_orders' AS source_name, count(*) AS rows_ingested,
      sum(CASE WHEN (unix_timestamp(_ingest_ts)-unix_timestamp(_file_mtime)) > 3600 THEN 1 ELSE 0 END) AS late_rows,
      round(avg(unix_timestamp(_ingest_ts)-unix_timestamp(_file_mtime))/60.0, 1) AS avg_arrival_lag_minutes,
      round(max(unix_timestamp(_ingest_ts)-unix_timestamp(_file_mtime))/60.0, 1) AS max_arrival_lag_minutes
    FROM mdd_platform.bronze.src_007_orders WHERE _file_mtime IS NOT NULL UNION ALL SELECT 'src_008_payments' AS source_name, count(*) AS rows_ingested,
      sum(CASE WHEN (unix_timestamp(_ingest_ts)-unix_timestamp(_file_mtime)) > 3600 THEN 1 ELSE 0 END) AS late_rows,
      round(avg(unix_timestamp(_ingest_ts)-unix_timestamp(_file_mtime))/60.0, 1) AS avg_arrival_lag_minutes,
      round(max(unix_timestamp(_ingest_ts)-unix_timestamp(_file_mtime))/60.0, 1) AS max_arrival_lag_minutes
    FROM mdd_platform.bronze.src_008_payments WHERE _file_mtime IS NOT NULL UNION ALL SELECT 'src_009_employees' AS source_name, count(*) AS rows_ingested,
      sum(CASE WHEN (unix_timestamp(_ingest_ts)-unix_timestamp(_file_mtime)) > 3600 THEN 1 ELSE 0 END) AS late_rows,
      round(avg(unix_timestamp(_ingest_ts)-unix_timestamp(_file_mtime))/60.0, 1) AS avg_arrival_lag_minutes,
      round(max(unix_timestamp(_ingest_ts)-unix_timestamp(_file_mtime))/60.0, 1) AS max_arrival_lag_minutes
    FROM mdd_platform.bronze.src_009_employees WHERE _file_mtime IS NOT NULL UNION ALL SELECT 'src_010_products' AS source_name, count(*) AS rows_ingested,
      sum(CASE WHEN (unix_timestamp(_ingest_ts)-unix_timestamp(_file_mtime)) > 3600 THEN 1 ELSE 0 END) AS late_rows,
      round(avg(unix_timestamp(_ingest_ts)-unix_timestamp(_file_mtime))/60.0, 1) AS avg_arrival_lag_minutes,
      round(max(unix_timestamp(_ingest_ts)-unix_timestamp(_file_mtime))/60.0, 1) AS max_arrival_lag_minutes
    FROM mdd_platform.bronze.src_010_products WHERE _file_mtime IS NOT NULL
;

-- ---------- mdd_platform.ops.v_notifications ----------
  depends on: -
CREATE OR REPLACE VIEW mdd_platform.ops.v_notifications (
  job_id COMMENT 'The ID of the job. Only unique within a single workspace.',
  job_name COMMENT 'The user-supplied name of the job.',
  trigger_type COMMENT 'The type of trigger for the job. `MULTIPLE` indicates the job has 2 or more triggers; in that case the singular `trigger` column is NULL and `triggers` carries every trigger. **Not populated for rows emitted before late November 2025**',
  paused COMMENT 'Indicates whether the job is paused. **Not populated for rows emitted before late November 2025**',
  email_notification_targets,
  webhook_notification_targets,
  notification_config_status)
DEFAULT COLLATION UTF8_BINARY
WITH SCHEMA COMPENSATION
AS SELECT j.job_id, j.name AS job_name, j.trigger_type, j.paused,
  0 AS email_notification_targets, 0 AS webhook_notification_targets,
  'not_configured' AS notification_config_status
FROM system.lakeflow.jobs j
WHERE j.job_id = 433265226360788 AND j.trigger_type = 'PERIODIC'
;

-- ---------- mdd_platform.ops.v_pii_access_list ----------
  depends on: -
CREATE OR REPLACE VIEW mdd_platform.ops.v_pii_access_list (
  event_time COMMENT 'Timestamp of the event',
  accessed_by,
  service_name COMMENT 'The name of the Databricks service that generated the audit event. See [service documentation](https://docs.databricks.com/aws/admin/account-settings/audit-logs#audit-log-services) for details.',
  action_name COMMENT 'The name of the action that has been performed as part of the audit event. Action names vary depending on the Databricks service (service_name). See [documentation of actions per service](https://docs.databricks.com/aws/admin/account-settings/audit-logs) for details.',
  object_name,
  response_status)
DEFAULT COLLATION UTF8_BINARY
WITH SCHEMA COMPENSATION
AS SELECT event_time, user_identity.email AS accessed_by, service_name, action_name,
  coalesce(request_params['table_full_name'], request_params['volume_full_name'],
    concat_ws(' | ', map_values(map_filter(request_params, (k,v) -> v LIKE '%mdd_platform%')))) AS object_name,
  response.status_code AS response_status
FROM system.access.audit
WHERE cast(request_params as string) LIKE '%mdd_platform%' AND event_date >= current_date() - 30
;

-- ---------- mdd_platform.ops.v_pii_coverage ----------
  depends on: -
CREATE OR REPLACE VIEW mdd_platform.ops.v_pii_coverage (
  table_name,
  column_name,
  declared_pii_type,
  governed_pii_tag,
  pii_type_tag,
  sensitivity_tag,
  mask_name,
  is_tagged,
  is_masked,
  governance_status)
DEFAULT COLLATION UTF8_BINARY
WITH SCHEMA COMPENSATION
AS WITH declared AS (
  SELECT source_name, explode(from_json(pii_columns, 'map<string,string>')) AS (column_name, pii_type)
  FROM mdd_platform.config.pipeline_configs WHERE active),
tags AS (
  SELECT table_name, column_name,
    max(CASE WHEN tag_name='pii' THEN tag_value END) AS governed_pii_tag,
    max(CASE WHEN tag_name='pii_type' THEN tag_value END) AS pii_type_tag,
    max(CASE WHEN tag_name='sensitivity' THEN tag_value END) AS sensitivity_tag
  FROM mdd_platform.information_schema.column_tags WHERE schema_name='silver' GROUP BY 1,2),
masks AS (SELECT table_name, column_name, mask_name FROM mdd_platform.information_schema.column_masks)
SELECT d.source_name AS table_name, d.column_name, d.pii_type AS declared_pii_type,
  t.governed_pii_tag, t.pii_type_tag, t.sensitivity_tag, m.mask_name,
  t.column_name IS NOT NULL AS is_tagged, m.column_name IS NOT NULL AS is_masked,
  CASE WHEN t.column_name IS NOT NULL AND m.column_name IS NOT NULL THEN 'fully_governed'
       WHEN t.column_name IS NOT NULL OR m.column_name IS NOT NULL THEN 'partial'
       ELSE 'not_governed' END AS governance_status
FROM declared d
LEFT JOIN tags t ON t.table_name=d.source_name AND t.column_name=d.column_name
LEFT JOIN masks m ON m.table_name=d.source_name AND m.column_name=d.column_name
;

-- ---------- mdd_platform.ops.v_pipeline_runs ----------
  depends on: -
CREATE OR REPLACE VIEW mdd_platform.ops.v_pipeline_runs (
  run_id,
  source_name,
  layer,
  status,
  rows_read,
  rows_written,
  rows_rescued,
  rows_quarantined,
  rows_merged,
  error_message,
  start_ts,
  end_ts,
  duration_seconds)
DEFAULT COLLATION UTF8_BINARY
WITH SCHEMA COMPENSATION
AS SELECT run_id, source_name, layer, status, rows_read, rows_written, rows_rescued,
  rows_quarantined, rows_merged, error_message, start_ts, end_ts,
  unix_timestamp(end_ts) - unix_timestamp(start_ts) AS duration_seconds
FROM mdd_platform.audit.run_log
;

-- ---------- mdd_platform.ops.v_quarantine_detail ----------
  depends on: -
CREATE OR REPLACE VIEW mdd_platform.ops.v_quarantine_detail (
  source_name,
  record_key,
  failed_rule,
  _batch_id,
  _ingest_ts,
  _quarantine_ts,
  quarantine_age_hours)
DEFAULT COLLATION UTF8_BINARY
WITH SCHEMA COMPENSATION
AS SELECT 'src_001_customers' AS source_name, `customer_id` AS record_key,
      explode(_failed_rules) AS failed_rule, _batch_id, _ingest_ts, _quarantine_ts,
      round((unix_timestamp(current_timestamp())-unix_timestamp(_quarantine_ts))/3600.0, 2) AS quarantine_age_hours
    FROM mdd_platform.quarantine.src_001_customers UNION ALL SELECT 'src_002_orders' AS source_name, `order_id` AS record_key,
      explode(_failed_rules) AS failed_rule, _batch_id, _ingest_ts, _quarantine_ts,
      round((unix_timestamp(current_timestamp())-unix_timestamp(_quarantine_ts))/3600.0, 2) AS quarantine_age_hours
    FROM mdd_platform.quarantine.src_002_orders UNION ALL SELECT 'src_003_payments' AS source_name, `payment_id` AS record_key,
      explode(_failed_rules) AS failed_rule, _batch_id, _ingest_ts, _quarantine_ts,
      round((unix_timestamp(current_timestamp())-unix_timestamp(_quarantine_ts))/3600.0, 2) AS quarantine_age_hours
    FROM mdd_platform.quarantine.src_003_payments UNION ALL SELECT 'src_004_employees' AS source_name, `employee_id` AS record_key,
      explode(_failed_rules) AS failed_rule, _batch_id, _ingest_ts, _quarantine_ts,
      round((unix_timestamp(current_timestamp())-unix_timestamp(_quarantine_ts))/3600.0, 2) AS quarantine_age_hours
    FROM mdd_platform.quarantine.src_004_employees UNION ALL SELECT 'src_005_products' AS source_name, `product_id` AS record_key,
      explode(_failed_rules) AS failed_rule, _batch_id, _ingest_ts, _quarantine_ts,
      round((unix_timestamp(current_timestamp())-unix_timestamp(_quarantine_ts))/3600.0, 2) AS quarantine_age_hours
    FROM mdd_platform.quarantine.src_005_products UNION ALL SELECT 'src_006_customers' AS source_name, `customer_id` AS record_key,
      explode(_failed_rules) AS failed_rule, _batch_id, _ingest_ts, _quarantine_ts,
      round((unix_timestamp(current_timestamp())-unix_timestamp(_quarantine_ts))/3600.0, 2) AS quarantine_age_hours
    FROM mdd_platform.quarantine.src_006_customers UNION ALL SELECT 'src_007_orders' AS source_name, `order_id` AS record_key,
      explode(_failed_rules) AS failed_rule, _batch_id, _ingest_ts, _quarantine_ts,
      round((unix_timestamp(current_timestamp())-unix_timestamp(_quarantine_ts))/3600.0, 2) AS quarantine_age_hours
    FROM mdd_platform.quarantine.src_007_orders UNION ALL SELECT 'src_008_payments' AS source_name, `payment_id` AS record_key,
      explode(_failed_rules) AS failed_rule, _batch_id, _ingest_ts, _quarantine_ts,
      round((unix_timestamp(current_timestamp())-unix_timestamp(_quarantine_ts))/3600.0, 2) AS quarantine_age_hours
    FROM mdd_platform.quarantine.src_008_payments UNION ALL SELECT 'src_009_employees' AS source_name, `employee_id` AS record_key,
      explode(_failed_rules) AS failed_rule, _batch_id, _ingest_ts, _quarantine_ts,
      round((unix_timestamp(current_timestamp())-unix_timestamp(_quarantine_ts))/3600.0, 2) AS quarantine_age_hours
    FROM mdd_platform.quarantine.src_009_employees UNION ALL SELECT 'src_010_products' AS source_name, `product_id` AS record_key,
      explode(_failed_rules) AS failed_rule, _batch_id, _ingest_ts, _quarantine_ts,
      round((unix_timestamp(current_timestamp())-unix_timestamp(_quarantine_ts))/3600.0, 2) AS quarantine_age_hours
    FROM mdd_platform.quarantine.src_010_products
;

-- ---------- mdd_platform.ops.v_quarantine_summary ----------
  depends on: v_quarantine_detail
CREATE OR REPLACE VIEW mdd_platform.ops.v_quarantine_summary (
  source_name,
  quarantined_records,
  quarantine_rows,
  distinct_failed_rules,
  oldest_age_hours,
  rows_beyond_24h_sla,
  aging_status)
DEFAULT COLLATION UTF8_BINARY
WITH SCHEMA COMPENSATION
AS SELECT source_name, count(DISTINCT record_key) AS quarantined_records,
  count(*) AS quarantine_rows, count(DISTINCT failed_rule) AS distinct_failed_rules,
  round(max(quarantine_age_hours), 2) AS oldest_age_hours,
  sum(CASE WHEN quarantine_age_hours > 24 THEN 1 ELSE 0 END) AS rows_beyond_24h_sla,
  CASE WHEN max(quarantine_age_hours) > 24 THEN 'SLA_breached' ELSE 'within_sla' END AS aging_status
FROM mdd_platform.ops.v_quarantine_detail GROUP BY source_name
;

-- ---------- mdd_platform.ops.v_rescued_data ----------
  depends on: -
CREATE OR REPLACE VIEW mdd_platform.ops.v_rescued_data (
  source_name,
  drift_column,
  source_file,
  _ingest_ts,
  _file_mtime,
  _batch_id)
DEFAULT COLLATION UTF8_BINARY
WITH SCHEMA COMPENSATION
AS SELECT 'src_001_customers' AS source_name,
      explode(filter(map_keys(m), c -> c != '_file_path')) AS drift_column,
      m['_file_path'] AS source_file, _ingest_ts, _file_mtime, _batch_id
    FROM (SELECT from_json(_rescued_data, 'map<string,string>') AS m, _ingest_ts, _file_mtime, _batch_id
          FROM mdd_platform.bronze.src_001_customers WHERE _rescued_data IS NOT NULL) UNION ALL SELECT 'src_002_orders' AS source_name,
      explode(filter(map_keys(m), c -> c != '_file_path')) AS drift_column,
      m['_file_path'] AS source_file, _ingest_ts, _file_mtime, _batch_id
    FROM (SELECT from_json(_rescued_data, 'map<string,string>') AS m, _ingest_ts, _file_mtime, _batch_id
          FROM mdd_platform.bronze.src_002_orders WHERE _rescued_data IS NOT NULL) UNION ALL SELECT 'src_003_payments' AS source_name,
      explode(filter(map_keys(m), c -> c != '_file_path')) AS drift_column,
      m['_file_path'] AS source_file, _ingest_ts, _file_mtime, _batch_id
    FROM (SELECT from_json(_rescued_data, 'map<string,string>') AS m, _ingest_ts, _file_mtime, _batch_id
          FROM mdd_platform.bronze.src_003_payments WHERE _rescued_data IS NOT NULL) UNION ALL SELECT 'src_004_employees' AS source_name,
      explode(filter(map_keys(m), c -> c != '_file_path')) AS drift_column,
      m['_file_path'] AS source_file, _ingest_ts, _file_mtime, _batch_id
    FROM (SELECT from_json(_rescued_data, 'map<string,string>') AS m, _ingest_ts, _file_mtime, _batch_id
          FROM mdd_platform.bronze.src_004_employees WHERE _rescued_data IS NOT NULL) UNION ALL SELECT 'src_005_products' AS source_name,
      explode(filter(map_keys(m), c -> c != '_file_path')) AS drift_column,
      m['_file_path'] AS source_file, _ingest_ts, _file_mtime, _batch_id
    FROM (SELECT from_json(_rescued_data, 'map<string,string>') AS m, _ingest_ts, _file_mtime, _batch_id
          FROM mdd_platform.bronze.src_005_products WHERE _rescued_data IS NOT NULL) UNION ALL SELECT 'src_006_customers' AS source_name,
      explode(filter(map_keys(m), c -> c != '_file_path')) AS drift_column,
      m['_file_path'] AS source_file, _ingest_ts, _file_mtime, _batch_id
    FROM (SELECT from_json(_rescued_data, 'map<string,string>') AS m, _ingest_ts, _file_mtime, _batch_id
          FROM mdd_platform.bronze.src_006_customers WHERE _rescued_data IS NOT NULL) UNION ALL SELECT 'src_007_orders' AS source_name,
      explode(filter(map_keys(m), c -> c != '_file_path')) AS drift_column,
      m['_file_path'] AS source_file, _ingest_ts, _file_mtime, _batch_id
    FROM (SELECT from_json(_rescued_data, 'map<string,string>') AS m, _ingest_ts, _file_mtime, _batch_id
          FROM mdd_platform.bronze.src_007_orders WHERE _rescued_data IS NOT NULL) UNION ALL SELECT 'src_008_payments' AS source_name,
      explode(filter(map_keys(m), c -> c != '_file_path')) AS drift_column,
      m['_file_path'] AS source_file, _ingest_ts, _file_mtime, _batch_id
    FROM (SELECT from_json(_rescued_data, 'map<string,string>') AS m, _ingest_ts, _file_mtime, _batch_id
          FROM mdd_platform.bronze.src_008_payments WHERE _rescued_data IS NOT NULL) UNION ALL SELECT 'src_009_employees' AS source_name,
      explode(filter(map_keys(m), c -> c != '_file_path')) AS drift_column,
      m['_file_path'] AS source_file, _ingest_ts, _file_mtime, _batch_id
    FROM (SELECT from_json(_rescued_data, 'map<string,string>') AS m, _ingest_ts, _file_mtime, _batch_id
          FROM mdd_platform.bronze.src_009_employees WHERE _rescued_data IS NOT NULL) UNION ALL SELECT 'src_010_products' AS source_name,
      explode(filter(map_keys(m), c -> c != '_file_path')) AS drift_column,
      m['_file_path'] AS source_file, _ingest_ts, _file_mtime, _batch_id
    FROM (SELECT from_json(_rescued_data, 'map<string,string>') AS m, _ingest_ts, _file_mtime, _batch_id
          FROM mdd_platform.bronze.src_010_products WHERE _rescued_data IS NOT NULL)
;

-- ---------- mdd_platform.ops.v_rescued_summary ----------
  depends on: v_rescued_data
CREATE OR REPLACE VIEW mdd_platform.ops.v_rescued_summary (
  source_name,
  rescued_files,
  distinct_drift_columns,
  affected_batches,
  rescued_values,
  latest_rescue_ts)
DEFAULT COLLATION UTF8_BINARY
WITH SCHEMA COMPENSATION
AS SELECT source_name, count(DISTINCT source_file) AS rescued_files,
  count(DISTINCT drift_column) AS distinct_drift_columns,
  count(DISTINCT _batch_id) AS affected_batches, count(*) AS rescued_values,
  max(_ingest_ts) AS latest_rescue_ts
FROM mdd_platform.ops.v_rescued_data GROUP BY source_name
;

-- ---------- mdd_platform.ops.v_run_health ----------
  depends on: -
CREATE OR REPLACE VIEW mdd_platform.ops.v_run_health (
  source_name,
  total_runs,
  successful_runs,
  failed_runs,
  remediated_runs,
  success_rate_pct,
  last_run_ts,
  avg_duration_seconds,
  total_rows_read,
  total_rows_merged,
  total_rows_quarantined,
  total_rows_rescued)
DEFAULT COLLATION UTF8_BINARY
WITH SCHEMA COMPENSATION
AS SELECT source_name, count(*) AS total_runs,
  sum(CASE WHEN status='success' THEN 1 ELSE 0 END) AS successful_runs,
  sum(CASE WHEN status='failed' THEN 1 ELSE 0 END) AS failed_runs,
  sum(CASE WHEN status='remediated' THEN 1 ELSE 0 END) AS remediated_runs,
  round(100.0*sum(CASE WHEN status IN ('success','remediated') THEN 1 ELSE 0 END)/count(*), 1) AS success_rate_pct,
  max(end_ts) AS last_run_ts,
  round(avg(unix_timestamp(end_ts)-unix_timestamp(start_ts)),1) AS avg_duration_seconds,
  sum(coalesce(rows_read,0)) AS total_rows_read, sum(coalesce(rows_merged,0)) AS total_rows_merged,
  sum(coalesce(rows_quarantined,0)) AS total_rows_quarantined, sum(coalesce(rows_rescued,0)) AS total_rows_rescued
FROM mdd_platform.audit.run_log GROUP BY source_name
;

-- ---------- mdd_platform.ops.v_spark_performance ----------
  depends on: -
CREATE OR REPLACE VIEW mdd_platform.ops.v_spark_performance (
  executed_by COMMENT 'The email address or username of the user who ran the statement.',
  execution_status COMMENT 'The statement termination state. Possible values are:

FINISHED: execution was successful

FAILED: execution failed with the reason for failure described in the accompanying error message

CANCELED: execution was canceled',
  statement_type COMMENT 'The statement type. For example: ALTER, COPY, and`INSERT`.',
  start_time COMMENT 'The time when Databricks received the request. Timezone information is recorded at the end of the value with +00:00 representing UTC.',
  total_duration_ms COMMENT 'Total execution time of the statement in milliseconds ( excluding result fetch time ).',
  execution_duration_ms COMMENT 'Time spent executing the statement in milliseconds.',
  compilation_duration_ms COMMENT 'Time spent loading metadata and optimizing the statement in milliseconds.',
  waiting_for_compute_duration_ms COMMENT 'Time spent waiting for compute resources to be provisioned in milliseconds.',
  read_partitions COMMENT 'The number of table partitions read after table partition pruning.',
  pruned_files COMMENT 'The number of pruned files during table partition and file pruning.',
  statement_snippet,
  performance_flag)
DEFAULT COLLATION UTF8_BINARY
WITH SCHEMA COMPENSATION
AS SELECT executed_by, execution_status, statement_type, start_time, total_duration_ms,
  execution_duration_ms, compilation_duration_ms, waiting_for_compute_duration_ms,
  read_partitions, pruned_files, left(statement_text, 120) AS statement_snippet,
  CASE WHEN execution_status != 'FINISHED' THEN 'error'
       WHEN total_duration_ms > 60000 THEN 'slow'
       WHEN waiting_for_compute_duration_ms > 30000 THEN 'compute_wait' ELSE 'ok' END AS performance_flag
FROM system.query.history
WHERE statement_text LIKE '%mdd_platform%' AND start_time >= current_timestamp() - INTERVAL 7 DAYS
;

-- ---------- mdd_platform.ops.v_storage_footprint ----------
  depends on: -
CREATE OR REPLACE VIEW mdd_platform.ops.v_storage_footprint (
  source_name,
  layer,
  table_name,
  row_count,
  file_count,
  bytes_on_disk,
  bytes_per_row)
COMMENT 'Storage footprint of every managed MDD table (bronze/silver/quarantine per source) plus raw landing files. Built dynamically over mdd_platform.config.pipeline_configs - re-run the generator cell after adding sources (same convention as the other union views). row_count is exact (count(*)). bytes_on_disk and file_count are EXACT from system.storage.table_metrics_history (latest daily snapshot; newly created tables first appear there the day after creation) falling back to ESTIMATES until telemetry lands: bytes estimated as row_count x raw bytes-per-row measured from the source landing CSVs (documented approximation, plus/minus 2x vs Parquet on disk); file_count estimated as the number of distinct write events (microbatch/merge timestamps). bytes_per_row = bytes_on_disk / row_count.'
DEFAULT COLLATION UTF8_BINARY
WITH SCHEMA COMPENSATION
AS WITH metrics AS (
  SELECT schema_name, table_name, active_bytes, active_files,
         row_number() OVER (PARTITION BY schema_name, table_name ORDER BY snapshot_date DESC) AS rn
  FROM system.storage.table_metrics_history WHERE catalog_name = 'mdd_platform'
),
landing_stats AS (
  
SELECT 'src_001_customers' AS source_name, count(*) AS file_count, sum(file_bytes) AS bytes, sum(rws) AS rws
FROM (SELECT _metadata.file_name, max(_metadata.file_size) AS file_bytes, count(*) AS rws
      FROM read_files('/Volumes/mdd_platform/landing/source_files/src_001_customers/', format => 'csv') GROUP BY 1) UNION ALL 
SELECT 'src_002_orders' AS source_name, count(*) AS file_count, sum(file_bytes) AS bytes, sum(rws) AS rws
FROM (SELECT _metadata.file_name, max(_metadata.file_size) AS file_bytes, count(*) AS rws
      FROM read_files('/Volumes/mdd_platform/landing/source_files/src_002_orders/', format => 'csv') GROUP BY 1) UNION ALL 
SELECT 'src_003_payments' AS source_name, count(*) AS file_count, sum(file_bytes) AS bytes, sum(rws) AS rws
FROM (SELECT _metadata.file_name, max(_metadata.file_size) AS file_bytes, count(*) AS rws
      FROM read_files('/Volumes/mdd_platform/landing/source_files/src_003_payments/', format => 'csv') GROUP BY 1) UNION ALL 
SELECT 'src_004_employees' AS source_name, count(*) AS file_count, sum(file_bytes) AS bytes, sum(rws) AS rws
FROM (SELECT _metadata.file_name, max(_metadata.file_size) AS file_bytes, count(*) AS rws
      FROM read_files('/Volumes/mdd_platform/landing/source_files/src_004_employees/', format => 'csv') GROUP BY 1) UNION ALL 
SELECT 'src_005_products' AS source_name, count(*) AS file_count, sum(file_bytes) AS bytes, sum(rws) AS rws
FROM (SELECT _metadata.file_name, max(_metadata.file_size) AS file_bytes, count(*) AS rws
      FROM read_files('/Volumes/mdd_platform/landing/source_files/src_005_products/', format => 'csv') GROUP BY 1) UNION ALL 
SELECT 'src_006_customers' AS source_name, count(*) AS file_count, sum(file_bytes) AS bytes, sum(rws) AS rws
FROM (SELECT _metadata.file_name, max(_metadata.file_size) AS file_bytes, count(*) AS rws
      FROM read_files('/Volumes/mdd_platform/landing/source_files/src_006_customers/', format => 'csv') GROUP BY 1) UNION ALL 
SELECT 'src_007_orders' AS source_name, count(*) AS file_count, sum(file_bytes) AS bytes, sum(rws) AS rws
FROM (SELECT _metadata.file_name, max(_metadata.file_size) AS file_bytes, count(*) AS rws
      FROM read_files('/Volumes/mdd_platform/landing/source_files/src_007_orders/', format => 'csv') GROUP BY 1) UNION ALL 
SELECT 'src_008_payments' AS source_name, count(*) AS file_count, sum(file_bytes) AS bytes, sum(rws) AS rws
FROM (SELECT _metadata.file_name, max(_metadata.file_size) AS file_bytes, count(*) AS rws
      FROM read_files('/Volumes/mdd_platform/landing/source_files/src_008_payments/', format => 'csv') GROUP BY 1) UNION ALL 
SELECT 'src_009_employees' AS source_name, count(*) AS file_count, sum(file_bytes) AS bytes, sum(rws) AS rws
FROM (SELECT _metadata.file_name, max(_metadata.file_size) AS file_bytes, count(*) AS rws
      FROM read_files('/Volumes/mdd_platform/landing/source_files/src_009_employees/', format => 'csv') GROUP BY 1) UNION ALL 
SELECT 'src_010_products' AS source_name, count(*) AS file_count, sum(file_bytes) AS bytes, sum(rws) AS rws
FROM (SELECT _metadata.file_name, max(_metadata.file_size) AS file_bytes, count(*) AS rws
      FROM read_files('/Volumes/mdd_platform/landing/source_files/src_010_products/', format => 'csv') GROUP BY 1)
),
table_stats AS (
  
SELECT 'src_001_customers' AS source_name, 'bronze' AS layer, 'mdd_platform.bronze.src_001_customers' AS table_name,
       count(*) AS row_count, count(DISTINCT _ingest_ts) AS est_write_events
FROM mdd_platform.bronze.src_001_customers UNION ALL 
SELECT 'src_001_customers' AS source_name, 'silver' AS layer, 'mdd_platform.silver.src_001_customers' AS table_name,
       count(*) AS row_count, count(DISTINCT _merged_ts) AS est_write_events
FROM mdd_platform.silver.src_001_customers UNION ALL 
SELECT 'src_001_customers' AS source_name, 'quarantine' AS layer, 'mdd_platform.quarantine.src_001_customers' AS table_name,
       count(*) AS row_count, count(DISTINCT _quarantine_ts) AS est_write_events
FROM mdd_platform.quarantine.src_001_customers UNION ALL 
SELECT 'src_002_orders' AS source_name, 'bronze' AS layer, 'mdd_platform.bronze.src_002_orders' AS table_name,
       count(*) AS row_count, count(DISTINCT _ingest_ts) AS est_write_events
FROM mdd_platform.bronze.src_002_orders UNION ALL 
SELECT 'src_002_orders' AS source_name, 'silver' AS layer, 'mdd_platform.silver.src_002_orders' AS table_name,
       count(*) AS row_count, count(DISTINCT _merged_ts) AS est_write_events
FROM mdd_platform.silver.src_002_orders UNION ALL 
SELECT 'src_002_orders' AS source_name, 'quarantine' AS layer, 'mdd_platform.quarantine.src_002_orders' AS table_name,
       count(*) AS row_count, count(DISTINCT _quarantine_ts) AS est_write_events
FROM mdd_platform.quarantine.src_002_orders UNION ALL 
SELECT 'src_003_payments' AS source_name, 'bronze' AS layer, 'mdd_platform.bronze.src_003_payments' AS table_name,
       count(*) AS row_count, count(DISTINCT _ingest_ts) AS est_write_events
FROM mdd_platform.bronze.src_003_payments UNION ALL 
SELECT 'src_003_payments' AS source_name, 'silver' AS layer, 'mdd_platform.silver.src_003_payments' AS table_name,
       count(*) AS row_count, count(DISTINCT _merged_ts) AS est_write_events
FROM mdd_platform.silver.src_003_payments UNION ALL 
SELECT 'src_003_payments' AS source_name, 'quarantine' AS layer, 'mdd_platform.quarantine.src_003_payments' AS table_name,
       count(*) AS row_count, count(DISTINCT _quarantine_ts) AS est_write_events
FROM mdd_platform.quarantine.src_003_payments UNION ALL 
SELECT 'src_004_employees' AS source_name, 'bronze' AS layer, 'mdd_platform.bronze.src_004_employees' AS table_name,
       count(*) AS row_count, count(DISTINCT _ingest_ts) AS est_write_events
FROM mdd_platform.bronze.src_004_employees UNION ALL 
SELECT 'src_004_employees' AS source_name, 'silver' AS layer, 'mdd_platform.silver.src_004_employees' AS table_name,
       count(*) AS row_count, count(DISTINCT _merged_ts) AS est_write_events
FROM mdd_platform.silver.src_004_employees UNION ALL 
SELECT 'src_004_employees' AS source_name, 'quarantine' AS layer, 'mdd_platform.quarantine.src_004_employees' AS table_name,
       count(*) AS row_count, count(DISTINCT _quarantine_ts) AS est_write_events
FROM mdd_platform.quarantine.src_004_employees UNION ALL 
SELECT 'src_005_products' AS source_name, 'bronze' AS layer, 'mdd_platform.bronze.src_005_products' AS table_name,
       count(*) AS row_count, count(DISTINCT _ingest_ts) AS est_write_events
FROM mdd_platform.bronze.src_005_products UNION ALL 
SELECT 'src_005_products' AS source_name, 'silver' AS layer, 'mdd_platform.silver.src_005_products' AS table_name,
       count(*) AS row_count, count(DISTINCT _merged_ts) AS est_write_events
FROM mdd_platform.silver.src_005_products UNION ALL 
SELECT 'src_005_products' AS source_name, 'quarantine' AS layer, 'mdd_platform.quarantine.src_005_products' AS table_name,
       count(*) AS row_count, count(DISTINCT _quarantine_ts) AS est_write_events
FROM mdd_platform.quarantine.src_005_products UNION ALL 
SELECT 'src_006_customers' AS source_name, 'bronze' AS layer, 'mdd_platform.bronze.src_006_customers' AS table_name,
       count(*) AS row_count, count(DISTINCT _ingest_ts) AS est_write_events
FROM mdd_platform.bronze.src_006_customers UNION ALL 
SELECT 'src_006_customers' AS source_name, 'silver' AS layer, 'mdd_platform.silver.src_006_customers' AS table_name,
       count(*) AS row_count, count(DISTINCT _merged_ts) AS est_write_events
FROM mdd_platform.silver.src_006_customers UNION ALL 
SELECT 'src_006_customers' AS source_name, 'quarantine' AS layer, 'mdd_platform.quarantine.src_006_customers' AS table_name,
       count(*) AS row_count, count(DISTINCT _quarantine_ts) AS est_write_events
FROM mdd_platform.quarantine.src_006_customers UNION ALL 
SELECT 'src_007_orders' AS source_name, 'bronze' AS layer, 'mdd_platform.bronze.src_007_orders' AS table_name,
       count(*) AS row_count, count(DISTINCT _ingest_ts) AS est_write_events
FROM mdd_platform.bronze.src_007_orders UNION ALL 
SELECT 'src_007_orders' AS source_name, 'silver' AS layer, 'mdd_platform.silver.src_007_orders' AS table_name,
       count(*) AS row_count, count(DISTINCT _merged_ts) AS est_write_events
FROM mdd_platform.silver.src_007_orders UNION ALL 
SELECT 'src_007_orders' AS source_name, 'quarantine' AS layer, 'mdd_platform.quarantine.src_007_orders' AS table_name,
       count(*) AS row_count, count(DISTINCT _quarantine_ts) AS est_write_events
FROM mdd_platform.quarantine.src_007_orders UNION ALL 
SELECT 'src_008_payments' AS source_name, 'bronze' AS layer, 'mdd_platform.bronze.src_008_payments' AS table_name,
       count(*) AS row_count, count(DISTINCT _ingest_ts) AS est_write_events
FROM mdd_platform.bronze.src_008_payments UNION ALL 
SELECT 'src_008_payments' AS source_name, 'silver' AS layer, 'mdd_platform.silver.src_008_payments' AS table_name,
       count(*) AS row_count, count(DISTINCT _merged_ts) AS est_write_events
FROM mdd_platform.silver.src_008_payments UNION ALL 
SELECT 'src_008_payments' AS source_name, 'quarantine' AS layer, 'mdd_platform.quarantine.src_008_payments' AS table_name,
       count(*) AS row_count, count(DISTINCT _quarantine_ts) AS est_write_events
FROM mdd_platform.quarantine.src_008_payments UNION ALL 
SELECT 'src_009_employees' AS source_name, 'bronze' AS layer, 'mdd_platform.bronze.src_009_employees' AS table_name,
       count(*) AS row_count, count(DISTINCT _ingest_ts) AS est_write_events
FROM mdd_platform.bronze.src_009_employees UNION ALL 
SELECT 'src_009_employees' AS source_name, 'silver' AS layer, 'mdd_platform.silver.src_009_employees' AS table_name,
       count(*) AS row_count, count(DISTINCT _merged_ts) AS est_write_events
FROM mdd_platform.silver.src_009_employees UNION ALL 
SELECT 'src_009_employees' AS source_name, 'quarantine' AS layer, 'mdd_platform.quarantine.src_009_employees' AS table_name,
       count(*) AS row_count, count(DISTINCT _quarantine_ts) AS est_write_events
FROM mdd_platform.quarantine.src_009_employees UNION ALL 
SELECT 'src_010_products' AS source_name, 'bronze' AS layer, 'mdd_platform.bronze.src_010_products' AS table_name,
       count(*) AS row_count, count(DISTINCT _ingest_ts) AS est_write_events
FROM mdd_platform.bronze.src_010_products UNION ALL 
SELECT 'src_010_products' AS source_name, 'silver' AS layer, 'mdd_platform.silver.src_010_products' AS table_name,
       count(*) AS row_count, count(DISTINCT _merged_ts) AS est_write_events
FROM mdd_platform.silver.src_010_products UNION ALL 
SELECT 'src_010_products' AS source_name, 'quarantine' AS layer, 'mdd_platform.quarantine.src_010_products' AS table_name,
       count(*) AS row_count, count(DISTINCT _quarantine_ts) AS est_write_events
FROM mdd_platform.quarantine.src_010_products
),
managed AS (
  SELECT t.source_name, t.layer, t.table_name, t.row_count,
         coalesce(m.active_files, t.est_write_events) AS file_count,
         coalesce(m.active_bytes, cast(round(t.row_count * greatest(ls.bytes / greatest(ls.rws, 1), 1), 0) AS bigint)) AS bytes_on_disk
  FROM table_stats t
  JOIN landing_stats ls ON ls.source_name = t.source_name
  LEFT JOIN metrics m ON m.table_name = t.source_name
        AND m.schema_name = CASE t.layer WHEN 'silver' THEN 'silver' WHEN 'quarantine' THEN 'quarantine' ELSE 'bronze' END
        AND m.rn = 1
)
SELECT source_name, layer, table_name, row_count, file_count, bytes_on_disk,
       round(bytes_on_disk / greatest(row_count, 1), 2) AS bytes_per_row
FROM managed
UNION ALL
SELECT ls.source_name, 'landing', '/Volumes/mdd_platform/landing/source_files/' || ls.source_name, ls.rws, ls.file_count, ls.bytes,
       round(ls.bytes / greatest(ls.rws, 1), 2)
FROM landing_stats ls
;

-- ---------- mdd_platform.ops.v_task_runs ----------
  depends on: -
CREATE OR REPLACE VIEW mdd_platform.ops.v_task_runs (
  run_id COMMENT 'The ID of the task run.',
  task_key COMMENT 'The reference key for a task in a job. This key is only unique within a single job.',
  result_state COMMENT 'The outcome of the job task run.',
  termination_code COMMENT 'The termination code of the task run. **Not populated for rows emitted before late August 2024.**',
  period_start_time COMMENT 'The start time for the task or for the time period. Timezone information is recorded at the end of the value with +00:00 representing UTC.',
  period_end_time COMMENT 'The end time for the task or for the time period. Timezone information is recorded at the end of the value with +00:00 representing UTC.',
  setup_duration_seconds COMMENT 'The duration of the setup phase for the task run in seconds. **Not populated for rows emitted before late November 2025**',
  execution_duration_seconds COMMENT 'The duration of the execution phase for the task run in seconds. **Not populated for rows emitted before late November 2025**',
  cleanup_duration_seconds COMMENT 'The duration of the cleanup phase for the task run in seconds. **Not populated for rows emitted before late November 2025**')
DEFAULT COLLATION UTF8_BINARY
WITH SCHEMA COMPENSATION
AS SELECT run_id, task_key, result_state, termination_code, period_start_time, period_end_time,
  setup_duration_seconds, execution_duration_seconds, cleanup_duration_seconds
FROM system.lakeflow.job_task_run_timeline WHERE job_id = 433265226360788
;

-- ---------- mdd_platform.ops.v_file_lifecycle_cost ----------
  depends on: v_storage_footprint
CREATE OR REPLACE VIEW mdd_platform.ops.v_file_lifecycle_cost (
  source_name,
  file_name,
  batch_id,
  run_id,
  run_ts,
  arrival_ts,
  bronze_ingest_ts,
  dq_ts,
  silver_merge_ts,
  arrival_to_bronze_seconds,
  bronze_run_seconds,
  dq_seconds,
  silver_merge_seconds,
  silver_run_seconds,
  total_lifecycle_seconds,
  raw_rows,
  bronze_rows,
  quarantined_rows,
  rescued_rows,
  silver_merged_rows,
  raw_file_bytes,
  bronze_bytes_pro_rata,
  silver_bytes_pro_rata,
  quarantine_bytes_pro_rata,
  total_storage_bytes,
  active_compute_seconds,
  price_per_dbu,
  dbus_allocated,
  cost_usd,
  cost_source,
  cost_per_row,
  cost_per_file,
  seconds_per_row)
COMMENT 'Per-file, per-microbatch lifecycle costing. DERIVATION (per-stage compute is not instrumented): stage durations are wall-clock spans between observed lifecycle events. arrival_to_bronze_seconds = bronze _ingest_ts - file mtime (exact). dq_seconds = quarantine write ts - bronze ingest ts (upper bound of DQ evaluation; when a file produced no quarantined rows the ingest-to-merge window is split 50/50 between DQ and silver merge - documented assumption). silver_merge_seconds = first silver _merged_ts - quarantine write ts. total_lifecycle_seconds = first _merged_ts - file mtime (end-to-end). Compute time for costing uses audit.run_log bronze/silver-layer run durations allocated pro-rata by raw row share within each run (bronze_run_seconds, silver_run_seconds). COST PRO-RATION: DBU cost is taken from system.billing.usage for orchestration job 433265226360788 when telemetry has landed (about 1 day lag) and allocated to files pro-rata by raw rows; until then it is ESTIMATED as active_compute_seconds / 3600 x 1.0 DBU per active compute-hour (assumed single-worker serverless jobs execution) x the serverless jobs DBU list price from system.billing.list_prices (cost_source marks the basis). STORAGE: raw_file_bytes exact from the landing volume; bronze/silver/quarantine bytes are pro-rata shares (by rows) of the table sizes in ops.v_storage_footprint (exact from system.storage.table_metrics_history once daily snapshots include the tables, estimated before that). Silver row attribution is pro-rata by raw rows when multiple files share one microbatch (documented).'
DEFAULT COLLATION UTF8_BINARY
WITH SCHEMA COMPENSATION
AS WITH
landing AS (

SELECT 'src_001_customers' AS source_name, _metadata.file_name AS file_name,
       cast(max(_metadata.file_modification_time) AS timestamp) AS file_mtime,
       max(_metadata.file_size) AS raw_file_bytes
FROM read_files('/Volumes/mdd_platform/landing/source_files/src_001_customers/', format => 'csv') GROUP BY 1, 2 UNION ALL 
SELECT 'src_002_orders' AS source_name, _metadata.file_name AS file_name,
       cast(max(_metadata.file_modification_time) AS timestamp) AS file_mtime,
       max(_metadata.file_size) AS raw_file_bytes
FROM read_files('/Volumes/mdd_platform/landing/source_files/src_002_orders/', format => 'csv') GROUP BY 1, 2 UNION ALL 
SELECT 'src_003_payments' AS source_name, _metadata.file_name AS file_name,
       cast(max(_metadata.file_modification_time) AS timestamp) AS file_mtime,
       max(_metadata.file_size) AS raw_file_bytes
FROM read_files('/Volumes/mdd_platform/landing/source_files/src_003_payments/', format => 'csv') GROUP BY 1, 2 UNION ALL 
SELECT 'src_004_employees' AS source_name, _metadata.file_name AS file_name,
       cast(max(_metadata.file_modification_time) AS timestamp) AS file_mtime,
       max(_metadata.file_size) AS raw_file_bytes
FROM read_files('/Volumes/mdd_platform/landing/source_files/src_004_employees/', format => 'csv') GROUP BY 1, 2 UNION ALL 
SELECT 'src_005_products' AS source_name, _metadata.file_name AS file_name,
       cast(max(_metadata.file_modification_time) AS timestamp) AS file_mtime,
       max(_metadata.file_size) AS raw_file_bytes
FROM read_files('/Volumes/mdd_platform/landing/source_files/src_005_products/', format => 'csv') GROUP BY 1, 2 UNION ALL 
SELECT 'src_006_customers' AS source_name, _metadata.file_name AS file_name,
       cast(max(_metadata.file_modification_time) AS timestamp) AS file_mtime,
       max(_metadata.file_size) AS raw_file_bytes
FROM read_files('/Volumes/mdd_platform/landing/source_files/src_006_customers/', format => 'csv') GROUP BY 1, 2 UNION ALL 
SELECT 'src_007_orders' AS source_name, _metadata.file_name AS file_name,
       cast(max(_metadata.file_modification_time) AS timestamp) AS file_mtime,
       max(_metadata.file_size) AS raw_file_bytes
FROM read_files('/Volumes/mdd_platform/landing/source_files/src_007_orders/', format => 'csv') GROUP BY 1, 2 UNION ALL 
SELECT 'src_008_payments' AS source_name, _metadata.file_name AS file_name,
       cast(max(_metadata.file_modification_time) AS timestamp) AS file_mtime,
       max(_metadata.file_size) AS raw_file_bytes
FROM read_files('/Volumes/mdd_platform/landing/source_files/src_008_payments/', format => 'csv') GROUP BY 1, 2 UNION ALL 
SELECT 'src_009_employees' AS source_name, _metadata.file_name AS file_name,
       cast(max(_metadata.file_modification_time) AS timestamp) AS file_mtime,
       max(_metadata.file_size) AS raw_file_bytes
FROM read_files('/Volumes/mdd_platform/landing/source_files/src_009_employees/', format => 'csv') GROUP BY 1, 2 UNION ALL 
SELECT 'src_010_products' AS source_name, _metadata.file_name AS file_name,
       cast(max(_metadata.file_modification_time) AS timestamp) AS file_mtime,
       max(_metadata.file_size) AS raw_file_bytes
FROM read_files('/Volumes/mdd_platform/landing/source_files/src_010_products/', format => 'csv') GROUP BY 1, 2
),
bronze_files AS (

SELECT 'src_001_customers' AS source_name, cast(_batch_id AS bigint) AS batch_id, _ingest_ts, _file_mtime,
       count(*) AS raw_rows, count(_rescued_data) AS rescued_rows
FROM mdd_platform.bronze.src_001_customers GROUP BY 1, 2, 3, 4 UNION ALL 
SELECT 'src_002_orders' AS source_name, cast(_batch_id AS bigint) AS batch_id, _ingest_ts, _file_mtime,
       count(*) AS raw_rows, count(_rescued_data) AS rescued_rows
FROM mdd_platform.bronze.src_002_orders GROUP BY 1, 2, 3, 4 UNION ALL 
SELECT 'src_003_payments' AS source_name, cast(_batch_id AS bigint) AS batch_id, _ingest_ts, _file_mtime,
       count(*) AS raw_rows, count(_rescued_data) AS rescued_rows
FROM mdd_platform.bronze.src_003_payments GROUP BY 1, 2, 3, 4 UNION ALL 
SELECT 'src_004_employees' AS source_name, cast(_batch_id AS bigint) AS batch_id, _ingest_ts, _file_mtime,
       count(*) AS raw_rows, count(_rescued_data) AS rescued_rows
FROM mdd_platform.bronze.src_004_employees GROUP BY 1, 2, 3, 4 UNION ALL 
SELECT 'src_005_products' AS source_name, cast(_batch_id AS bigint) AS batch_id, _ingest_ts, _file_mtime,
       count(*) AS raw_rows, count(_rescued_data) AS rescued_rows
FROM mdd_platform.bronze.src_005_products GROUP BY 1, 2, 3, 4 UNION ALL 
SELECT 'src_006_customers' AS source_name, cast(_batch_id AS bigint) AS batch_id, _ingest_ts, _file_mtime,
       count(*) AS raw_rows, count(_rescued_data) AS rescued_rows
FROM mdd_platform.bronze.src_006_customers GROUP BY 1, 2, 3, 4 UNION ALL 
SELECT 'src_007_orders' AS source_name, cast(_batch_id AS bigint) AS batch_id, _ingest_ts, _file_mtime,
       count(*) AS raw_rows, count(_rescued_data) AS rescued_rows
FROM mdd_platform.bronze.src_007_orders GROUP BY 1, 2, 3, 4 UNION ALL 
SELECT 'src_008_payments' AS source_name, cast(_batch_id AS bigint) AS batch_id, _ingest_ts, _file_mtime,
       count(*) AS raw_rows, count(_rescued_data) AS rescued_rows
FROM mdd_platform.bronze.src_008_payments GROUP BY 1, 2, 3, 4 UNION ALL 
SELECT 'src_009_employees' AS source_name, cast(_batch_id AS bigint) AS batch_id, _ingest_ts, _file_mtime,
       count(*) AS raw_rows, count(_rescued_data) AS rescued_rows
FROM mdd_platform.bronze.src_009_employees GROUP BY 1, 2, 3, 4 UNION ALL 
SELECT 'src_010_products' AS source_name, cast(_batch_id AS bigint) AS batch_id, _ingest_ts, _file_mtime,
       count(*) AS raw_rows, count(_rescued_data) AS rescued_rows
FROM mdd_platform.bronze.src_010_products GROUP BY 1, 2, 3, 4
),
quarantine_batches AS (

SELECT 'src_001_customers' AS source_name, cast(_batch_id AS bigint) AS batch_id, _ingest_ts,
       min(_quarantine_ts) AS dq_ts, count(*) AS quarantined_rows
FROM mdd_platform.quarantine.src_001_customers GROUP BY 1, 2, 3 UNION ALL 
SELECT 'src_002_orders' AS source_name, cast(_batch_id AS bigint) AS batch_id, _ingest_ts,
       min(_quarantine_ts) AS dq_ts, count(*) AS quarantined_rows
FROM mdd_platform.quarantine.src_002_orders GROUP BY 1, 2, 3 UNION ALL 
SELECT 'src_003_payments' AS source_name, cast(_batch_id AS bigint) AS batch_id, _ingest_ts,
       min(_quarantine_ts) AS dq_ts, count(*) AS quarantined_rows
FROM mdd_platform.quarantine.src_003_payments GROUP BY 1, 2, 3 UNION ALL 
SELECT 'src_004_employees' AS source_name, cast(_batch_id AS bigint) AS batch_id, _ingest_ts,
       min(_quarantine_ts) AS dq_ts, count(*) AS quarantined_rows
FROM mdd_platform.quarantine.src_004_employees GROUP BY 1, 2, 3 UNION ALL 
SELECT 'src_005_products' AS source_name, cast(_batch_id AS bigint) AS batch_id, _ingest_ts,
       min(_quarantine_ts) AS dq_ts, count(*) AS quarantined_rows
FROM mdd_platform.quarantine.src_005_products GROUP BY 1, 2, 3 UNION ALL 
SELECT 'src_006_customers' AS source_name, cast(_batch_id AS bigint) AS batch_id, _ingest_ts,
       min(_quarantine_ts) AS dq_ts, count(*) AS quarantined_rows
FROM mdd_platform.quarantine.src_006_customers GROUP BY 1, 2, 3 UNION ALL 
SELECT 'src_007_orders' AS source_name, cast(_batch_id AS bigint) AS batch_id, _ingest_ts,
       min(_quarantine_ts) AS dq_ts, count(*) AS quarantined_rows
FROM mdd_platform.quarantine.src_007_orders GROUP BY 1, 2, 3 UNION ALL 
SELECT 'src_008_payments' AS source_name, cast(_batch_id AS bigint) AS batch_id, _ingest_ts,
       min(_quarantine_ts) AS dq_ts, count(*) AS quarantined_rows
FROM mdd_platform.quarantine.src_008_payments GROUP BY 1, 2, 3 UNION ALL 
SELECT 'src_009_employees' AS source_name, cast(_batch_id AS bigint) AS batch_id, _ingest_ts,
       min(_quarantine_ts) AS dq_ts, count(*) AS quarantined_rows
FROM mdd_platform.quarantine.src_009_employees GROUP BY 1, 2, 3 UNION ALL 
SELECT 'src_010_products' AS source_name, cast(_batch_id AS bigint) AS batch_id, _ingest_ts,
       min(_quarantine_ts) AS dq_ts, count(*) AS quarantined_rows
FROM mdd_platform.quarantine.src_010_products GROUP BY 1, 2, 3
),
silver_batches AS (

SELECT 'src_001_customers' AS source_name, _ingest_ts, count(*) AS silver_rows, min(_merged_ts) AS first_merge_ts
FROM mdd_platform.silver.src_001_customers GROUP BY 1, 2 UNION ALL 
SELECT 'src_002_orders' AS source_name, _ingest_ts, count(*) AS silver_rows, min(_merged_ts) AS first_merge_ts
FROM mdd_platform.silver.src_002_orders GROUP BY 1, 2 UNION ALL 
SELECT 'src_003_payments' AS source_name, _ingest_ts, count(*) AS silver_rows, min(_merged_ts) AS first_merge_ts
FROM mdd_platform.silver.src_003_payments GROUP BY 1, 2 UNION ALL 
SELECT 'src_004_employees' AS source_name, _ingest_ts, count(*) AS silver_rows, min(_merged_ts) AS first_merge_ts
FROM mdd_platform.silver.src_004_employees GROUP BY 1, 2 UNION ALL 
SELECT 'src_005_products' AS source_name, _ingest_ts, count(*) AS silver_rows, min(_merged_ts) AS first_merge_ts
FROM mdd_platform.silver.src_005_products GROUP BY 1, 2 UNION ALL 
SELECT 'src_006_customers' AS source_name, _ingest_ts, count(*) AS silver_rows, min(_merged_ts) AS first_merge_ts
FROM mdd_platform.silver.src_006_customers GROUP BY 1, 2 UNION ALL 
SELECT 'src_007_orders' AS source_name, _ingest_ts, count(*) AS silver_rows, min(_merged_ts) AS first_merge_ts
FROM mdd_platform.silver.src_007_orders GROUP BY 1, 2 UNION ALL 
SELECT 'src_008_payments' AS source_name, _ingest_ts, count(*) AS silver_rows, min(_merged_ts) AS first_merge_ts
FROM mdd_platform.silver.src_008_payments GROUP BY 1, 2 UNION ALL 
SELECT 'src_009_employees' AS source_name, _ingest_ts, count(*) AS silver_rows, min(_merged_ts) AS first_merge_ts
FROM mdd_platform.silver.src_009_employees GROUP BY 1, 2 UNION ALL 
SELECT 'src_010_products' AS source_name, _ingest_ts, count(*) AS silver_rows, min(_merged_ts) AS first_merge_ts
FROM mdd_platform.silver.src_010_products GROUP BY 1, 2
),
bronze_runs AS (
  SELECT run_id, source_name, start_ts, end_ts, coalesce(rows_read, 0) AS run_rows,
         greatest(unix_timestamp(end_ts) - unix_timestamp(start_ts), 0) AS run_seconds
  FROM mdd_platform.audit.run_log WHERE layer = 'bronze'
),
silver_runs AS (
  SELECT run_id, source_name, start_ts, coalesce(rows_merged, 0) AS run_rows,
         greatest(unix_timestamp(end_ts) - unix_timestamp(start_ts), 0) AS run_seconds
  FROM mdd_platform.audit.run_log WHERE layer = 'silver'
),
files AS (
  SELECT b.source_name, l.file_name, b.batch_id, b._ingest_ts AS bronze_ingest_ts,
         l.file_mtime AS arrival_ts, l.raw_file_bytes,
         b.raw_rows, b.raw_rows AS bronze_rows, b.rescued_rows
  FROM bronze_files b
  JOIN landing l ON l.source_name = b.source_name AND l.file_mtime = b._file_mtime
),
batch_totals AS (
  SELECT source_name, bronze_ingest_ts, sum(raw_rows) AS batch_raw_rows
  FROM files GROUP BY 1, 2
),
f2 AS (
  SELECT fs.*, bt.batch_raw_rows, qb.dq_ts,
         round(coalesce(qb.quarantined_rows, 0) * fs.raw_rows / greatest(bt.batch_raw_rows, 1), 2) AS quarantined_rows,
         sb.silver_rows AS silver_batch_rows, sb.first_merge_ts,
         jr.run_id AS bronze_run_id, jr.start_ts AS bronze_run_ts,
         coalesce(jr.run_seconds, 0) AS bronze_run_seconds_total, coalesce(jr.run_rows, 0) AS bronze_run_rows
  FROM files fs
  JOIN batch_totals bt ON bt.source_name = fs.source_name AND bt.bronze_ingest_ts = fs.bronze_ingest_ts
  LEFT JOIN quarantine_batches qb ON qb.source_name = fs.source_name AND qb._ingest_ts = fs.bronze_ingest_ts
  LEFT JOIN silver_batches sb ON sb.source_name = fs.source_name AND sb._ingest_ts = fs.bronze_ingest_ts
  LEFT JOIN bronze_runs jr ON jr.source_name = fs.source_name AND fs.bronze_ingest_ts BETWEEN jr.start_ts AND jr.end_ts
),
f3 AS (
  SELECT f2.*, sr.run_seconds AS silver_run_seconds_total, sr.run_rows AS silver_run_rows,
         row_number() OVER (
           PARTITION BY f2.source_name, f2.file_name
           ORDER BY abs(unix_timestamp(sr.start_ts) - coalesce(unix_timestamp(f2.first_merge_ts), unix_timestamp(f2.bronze_ingest_ts)))
         ) AS rn
  FROM f2 LEFT JOIN silver_runs sr ON sr.source_name = f2.source_name
),
f4 AS (
  SELECT f3.*,
         greatest(unix_timestamp(f3.bronze_ingest_ts) - unix_timestamp(f3.arrival_ts), 0) AS arrival_to_bronze_seconds,
         round(coalesce(f3.bronze_run_seconds_total, 0) * f3.raw_rows / greatest(f3.bronze_run_rows, 1), 3) AS bronze_run_seconds,
         CASE WHEN f3.dq_ts IS NOT NULL THEN greatest(unix_timestamp(f3.dq_ts) - unix_timestamp(f3.bronze_ingest_ts), 0)
              ELSE greatest(unix_timestamp(f3.first_merge_ts) - unix_timestamp(f3.bronze_ingest_ts), 0) * 0.5 END AS dq_seconds,
         CASE WHEN f3.dq_ts IS NOT NULL THEN greatest(unix_timestamp(f3.first_merge_ts) - unix_timestamp(f3.dq_ts), 0)
              ELSE greatest(unix_timestamp(f3.first_merge_ts) - unix_timestamp(f3.bronze_ingest_ts), 0) * 0.5 END AS silver_merge_seconds,
         greatest(unix_timestamp(f3.first_merge_ts) - unix_timestamp(f3.arrival_ts), 0) AS total_lifecycle_seconds,
         round(coalesce(f3.silver_batch_rows, 0) * f3.raw_rows / greatest(f3.batch_raw_rows, 1), 1) AS silver_merged_rows,
         round(coalesce(f3.silver_run_seconds_total, 0) * (coalesce(f3.silver_batch_rows, 0) * f3.raw_rows / greatest(f3.batch_raw_rows, 1)) / greatest(f3.silver_run_rows, 1), 3) AS silver_run_seconds
  FROM f3 WHERE rn = 1
),
f5 AS (
  SELECT f4.*,
         fpb.bytes_on_disk * f4.raw_rows / greatest(fpb.row_count, 1) AS bronze_bytes_pro_rata,
         fps.bytes_on_disk * f4.silver_merged_rows / greatest(fps.row_count, 1) AS silver_bytes_pro_rata,
         fpq.bytes_on_disk * f4.quarantined_rows / greatest(fpq.row_count, 1) AS quarantine_bytes_pro_rata,
         coalesce(f4.bronze_run_seconds, 0) + coalesce(f4.silver_run_seconds, 0) AS active_compute_seconds
  FROM f4
  LEFT JOIN mdd_platform.ops.v_storage_footprint fpb ON fpb.source_name = f4.source_name AND fpb.layer = 'bronze'
  LEFT JOIN mdd_platform.ops.v_storage_footprint fps ON fps.source_name = f4.source_name AND fps.layer = 'silver'
  LEFT JOIN mdd_platform.ops.v_storage_footprint fpq ON fpq.source_name = f4.source_name AND fpq.layer = 'quarantine'
),
job_usage AS (
  SELECT sum(usage_quantity) AS actual_dbus
  FROM system.billing.usage WHERE usage_metadata.job_id = '433265226360788'
),
price AS (
  SELECT min(pricing.default) AS price_per_dbu
  FROM system.billing.list_prices WHERE sku_name LIKE '%JOBS_SERVERLESS%' AND price_end_time IS NULL
),
grand AS (SELECT sum(raw_rows) AS total_raw_rows FROM f5)
SELECT
  f5.source_name, f5.file_name, f5.batch_id, f5.bronze_run_id AS run_id, f5.bronze_run_ts AS run_ts,
  f5.arrival_ts, f5.bronze_ingest_ts, f5.dq_ts, f5.first_merge_ts AS silver_merge_ts,
  cast(f5.arrival_to_bronze_seconds AS bigint) AS arrival_to_bronze_seconds,
  f5.bronze_run_seconds, round(f5.dq_seconds, 3) AS dq_seconds, round(f5.silver_merge_seconds, 3) AS silver_merge_seconds,
  f5.silver_run_seconds, cast(f5.total_lifecycle_seconds AS bigint) AS total_lifecycle_seconds,
  cast(f5.raw_rows AS bigint) AS raw_rows, cast(f5.bronze_rows AS bigint) AS bronze_rows,
  f5.quarantined_rows, cast(f5.rescued_rows AS bigint) AS rescued_rows, f5.silver_merged_rows,
  cast(f5.raw_file_bytes AS bigint) AS raw_file_bytes,
  cast(round(f5.bronze_bytes_pro_rata, 0) AS bigint) AS bronze_bytes_pro_rata,
  cast(round(f5.silver_bytes_pro_rata, 0) AS bigint) AS silver_bytes_pro_rata,
  cast(round(f5.quarantine_bytes_pro_rata, 0) AS bigint) AS quarantine_bytes_pro_rata,
  cast(round(f5.raw_file_bytes + coalesce(f5.bronze_bytes_pro_rata, 0) + coalesce(f5.silver_bytes_pro_rata, 0) + coalesce(f5.quarantine_bytes_pro_rata, 0), 0) AS bigint) AS total_storage_bytes,
  round(f5.active_compute_seconds, 3) AS active_compute_seconds,
  p.price_per_dbu,
  CASE WHEN ju.actual_dbus IS NOT NULL THEN round(ju.actual_dbus * f5.raw_rows / greatest(g.total_raw_rows, 1), 6)
       ELSE round(f5.active_compute_seconds / 3600.0, 8) END AS dbus_allocated,
  CASE WHEN ju.actual_dbus IS NOT NULL THEN round(ju.actual_dbus * p.price_per_dbu * f5.raw_rows / greatest(g.total_raw_rows, 1), 6)
       ELSE round(f5.active_compute_seconds / 3600.0 * p.price_per_dbu, 6) END AS cost_usd,
  CASE WHEN ju.actual_dbus IS NOT NULL THEN 'billing_usage' ELSE 'estimated' END AS cost_source,
  round((CASE WHEN ju.actual_dbus IS NOT NULL THEN ju.actual_dbus * p.price_per_dbu * f5.raw_rows / greatest(g.total_raw_rows, 1)
       ELSE f5.active_compute_seconds / 3600.0 * p.price_per_dbu END) / greatest(f5.raw_rows, 1), 8) AS cost_per_row,
  CASE WHEN ju.actual_dbus IS NOT NULL THEN round(ju.actual_dbus * p.price_per_dbu * f5.raw_rows / greatest(g.total_raw_rows, 1), 6)
       ELSE round(f5.active_compute_seconds / 3600.0 * p.price_per_dbu, 6) END AS cost_per_file,
  round(f5.total_lifecycle_seconds / greatest(f5.raw_rows, 1), 4) AS seconds_per_row
FROM f5
CROSS JOIN job_usage ju
CROSS JOIN price p
CROSS JOIN grand g
;

-- ---------- mdd_platform.ops.v_lifecycle_cost_kpis ----------
  depends on: v_file_lifecycle_cost, v_storage_footprint
CREATE OR REPLACE VIEW mdd_platform.ops.v_lifecycle_cost_kpis (
  source_name,
  total_estimated_cost_usd,
  cost_per_file_usd,
  cost_per_row_usd,
  cost_per_mb_usd,
  avg_lifecycle_seconds_per_file,
  total_storage_bytes,
  estimated_memory_gb_hours,
  files_processed,
  total_rows_processed)
COMMENT 'Cost and capacity KPIs per source plus grand total (source_name = ALL_SOURCES). total_estimated_cost_usd = sum of per-file allocated DBU cost (billing-based once system.billing.usage rows for orchestration job 433265226360788 land, about 1 day lag; estimated from active compute time x DBU list price before that - see v_file_lifecycle_cost). cost_per_mb_usd is over raw landing MB. total_storage_bytes = raw landing + bronze + silver + quarantine table bytes from v_storage_footprint (exact from system.storage.table_metrics_history once daily snapshots include the tables, estimated before). estimated_memory_gb_hours = assumed 8 GB worker memory x active compute hours (bronze+silver run durations) - serverless jobs workers are not directly observable, so this is a documented planning assumption, not a metered value.'
DEFAULT COLLATION UTF8_BINARY
WITH SCHEMA COMPENSATION
AS WITH f AS (SELECT * FROM mdd_platform.ops.v_file_lifecycle_cost),
storage AS (
  SELECT source_name, sum(bytes_on_disk) AS total_storage_bytes
  FROM mdd_platform.ops.v_storage_footprint GROUP BY 1
),
per_source AS (
  SELECT f.source_name,
         sum(f.cost_usd) AS total_cost,
         count(*) AS files,
         sum(f.raw_rows) AS raw_rows,
         sum(f.raw_file_bytes) AS raw_bytes,
         avg(f.total_lifecycle_seconds) AS avg_life,
         sum(f.active_compute_seconds) AS active_seconds,
         max(s.total_storage_bytes) AS storage_bytes
  FROM f JOIN storage s USING (source_name)
  GROUP BY 1
)
SELECT source_name,
       round(total_cost, 4) AS total_estimated_cost_usd,
       round(total_cost / greatest(files, 1), 4) AS cost_per_file_usd,
       round(total_cost / greatest(raw_rows, 1), 8) AS cost_per_row_usd,
       round(total_cost / greatest(raw_bytes / 1048576.0, 0.000001), 8) AS cost_per_mb_usd,
       round(avg_life, 1) AS avg_lifecycle_seconds_per_file,
       cast(storage_bytes AS bigint) AS total_storage_bytes,
       round(8.0 * active_seconds / 3600.0, 4) AS estimated_memory_gb_hours,
       cast(files AS bigint) AS files_processed,
       cast(raw_rows AS bigint) AS total_rows_processed
FROM per_source
UNION ALL
SELECT 'ALL_SOURCES',
       round(sum(total_cost), 4),
       round(sum(total_cost) / greatest(sum(files), 1), 4),
       round(sum(total_cost) / greatest(sum(raw_rows), 1), 8),
       round(sum(total_cost) / greatest(sum(raw_bytes) / 1048576.0, 0.000001), 8),
       round(sum(avg_life * files) / greatest(sum(files), 1), 1),
       cast(sum(storage_bytes) AS bigint),
       round(8.0 * sum(active_seconds) / 3600.0, 4),
       cast(sum(files) AS bigint),
       cast(sum(raw_rows) AS bigint)
FROM per_source
;

-- ---------- mdd_platform.ops.v_ops_kpi_summary ----------
  depends on: v_dq_rule_metrics, v_freshness_sla, v_job_runs, v_late_arrivals, v_pii_coverage, v_pipeline_runs
CREATE OR REPLACE VIEW mdd_platform.ops.v_ops_kpi_summary (
  active_sources,
  job_runs,
  successful_job_runs,
  pipeline_success_rate_pct,
  total_rows_processed,
  total_rows_quarantined,
  total_rows_rescued,
  failing_rules,
  fully_governed_pii_columns,
  pii_governance_gaps,
  sources_with_late_arrivals,
  stale_or_critical_sources)
DEFAULT COLLATION UTF8_BINARY
WITH SCHEMA COMPENSATION
AS SELECT (SELECT count(*) FROM mdd_platform.config.pipeline_configs WHERE active) AS active_sources,
  (SELECT count(*) FROM mdd_platform.ops.v_job_runs) AS job_runs,
  (SELECT sum(CASE WHEN result_state='SUCCEEDED' THEN 1 ELSE 0 END) FROM mdd_platform.ops.v_job_runs) AS successful_job_runs,
  (SELECT round(100.0*sum(CASE WHEN status IN ('success','remediated') THEN 1 ELSE 0 END)/greatest(count(*),1),1) FROM mdd_platform.ops.v_pipeline_runs) AS pipeline_success_rate_pct,
  (SELECT sum(rows_read) FROM mdd_platform.ops.v_pipeline_runs) AS total_rows_processed,
  (SELECT sum(rows_quarantined) FROM mdd_platform.ops.v_pipeline_runs) AS total_rows_quarantined,
  (SELECT sum(rows_rescued) FROM mdd_platform.ops.v_pipeline_runs) AS total_rows_rescued,
  (SELECT count(DISTINCT rule_name) FROM mdd_platform.ops.v_dq_rule_metrics WHERE rule_status='failing') AS failing_rules,
  (SELECT count(*) FROM mdd_platform.ops.v_pii_coverage WHERE governance_status='fully_governed') AS fully_governed_pii_columns,
  (SELECT count(*) FROM mdd_platform.ops.v_pii_coverage WHERE governance_status!='fully_governed') AS pii_governance_gaps,
  (SELECT count(*) FROM mdd_platform.ops.v_late_arrivals WHERE late_rows > 0) AS sources_with_late_arrivals,
  (SELECT count(*) FROM mdd_platform.ops.v_freshness_sla WHERE freshness_status!='fresh') AS stale_or_critical_sources
;

-- ---------- mdd_platform.ops.v_stage_cost_summary ----------
  depends on: v_file_lifecycle_cost
CREATE OR REPLACE VIEW mdd_platform.ops.v_stage_cost_summary (
  source_name,
  layer,
  total_duration_seconds,
  total_cost_usd,
  rows_processed,
  cost_per_1k_rows,
  avg_stage_latency_seconds)
COMMENT 'Cost summary per source x pipeline stage (bronze ingest / data quality / silver merge). Built from ops.v_file_lifecycle_cost: stage durations are that view s per-file stage seconds (bronze = bronze-layer run_log compute duration pro-rated by row share; dq and silver = observed wall-clock spans between lifecycle events, upper bounds of stage compute since per-stage compute is not instrumented). total_cost_usd = per-file allocated DBU cost (see v_file_lifecycle_cost cost model) allocated to the stage pro-rata by stage seconds share of total (bronze+dq+silver) stage time. cost_per_1k_rows = stage cost per 1,000 rows processed. avg_stage_latency_seconds = average per-file stage duration.'
DEFAULT COLLATION UTF8_BINARY
WITH SCHEMA COMPENSATION
AS WITH stages AS (
  SELECT source_name, 'bronze' AS layer, bronze_run_seconds AS stage_seconds, raw_rows AS rows_processed
  FROM mdd_platform.ops.v_file_lifecycle_cost
  UNION ALL
  SELECT source_name, 'dq' AS layer, dq_seconds AS stage_seconds, raw_rows
  FROM mdd_platform.ops.v_file_lifecycle_cost
  UNION ALL
  SELECT source_name, 'silver' AS layer, silver_merge_seconds AS stage_seconds, silver_merged_rows
  FROM mdd_platform.ops.v_file_lifecycle_cost
),
file_cost AS (
  SELECT source_name,
         sum(cost_usd) AS total_cost,
         sum(coalesce(bronze_run_seconds, 0) + coalesce(dq_seconds, 0) + coalesce(silver_merge_seconds, 0)) AS total_stage_seconds
  FROM mdd_platform.ops.v_file_lifecycle_cost GROUP BY 1
)
SELECT s.source_name, s.layer,
       round(sum(s.stage_seconds), 1) AS total_duration_seconds,
       round(sum(coalesce(s.stage_seconds, 0)) / greatest(fc.total_stage_seconds, 0.001) * fc.total_cost, 6) AS total_cost_usd,
       cast(sum(s.rows_processed) AS bigint) AS rows_processed,
       round(1000 * sum(coalesce(s.stage_seconds, 0)) / greatest(fc.total_stage_seconds, 0.001) * fc.total_cost
             / greatest(sum(s.rows_processed), 1), 6) AS cost_per_1k_rows,
       round(avg(s.stage_seconds), 1) AS avg_stage_latency_seconds
FROM stages s JOIN file_cost fc USING (source_name)
GROUP BY s.source_name, s.layer, fc.total_cost, fc.total_stage_seconds
;

-- ==========================================================================
-- Section C: metric views (run last; they reference Section B views)
-- ==========================================================================

-- ---------- mdd_platform.ops.mv_data_quality_kpis ----------
CREATE VIEW mdd_platform.ops.mv_data_quality_kpis (
  Source,
  Rule,
  Rule Status,
  Rules Evaluated,
  Total Failed Rows,
  Total Passed Rows,
  Failure Rate Pct)
COMMENT 'Data quality KPIs per source and rule'
WITH METRICS
LANGUAGE YAML
AS
$$
version: 1.1

source: mdd_platform.ops.v_dq_rule_metrics

comment: Data quality KPIs per source and rule

dimensions:
  - name: Source
    expr: source_name

  - name: Rule
    expr: rule_name

  - name: Rule Status
    expr: rule_status

measures:
  - name: Rules Evaluated
    expr: COUNT(1)

  - name: Total Failed Rows
    expr: SUM(failed_rows)

  - name: Total Passed Rows
    expr: SUM(passed_rows)

  - name: Failure Rate Pct
    expr: "100.0 * SUM(failed_rows) / GREATEST(SUM(passed_rows) + SUM(failed_rows),\
      \ 1)"
$$


-- ---------- mdd_platform.ops.mv_governance_kpis ----------
CREATE VIEW mdd_platform.ops.mv_governance_kpis (
  Table,
  PII Type,
  Governance Status,
  PII Columns COMMENT 'Declared PII columns',
  Fully Governed,
  Governance Gaps,
  Coverage Pct)
COMMENT 'PII governance coverage KPIs'
WITH METRICS
LANGUAGE YAML
AS
$$
version: 1.1

source: mdd_platform.ops.v_pii_coverage

comment: PII governance coverage KPIs

dimensions:
  - name: Table
    expr: table_name

  - name: PII Type
    expr: declared_pii_type

  - name: Governance Status
    expr: governance_status

measures:
  - name: PII Columns
    expr: COUNT(1)
    comment: Declared PII columns

  - name: Fully Governed
    expr: SUM(CASE WHEN governance_status = 'fully_governed' THEN 1 ELSE 0 END)

  - name: Governance Gaps
    expr: SUM(CASE WHEN governance_status != 'fully_governed' THEN 1 ELSE 0 END)

  - name: Coverage Pct
    expr: "100.0 * SUM(CASE WHEN governance_status = 'fully_governed' THEN 1 ELSE\
      \ 0 END) / GREATEST(COUNT(1), 1)"
$$


-- ---------- mdd_platform.ops.mv_pipeline_kpis ----------
CREATE VIEW mdd_platform.ops.mv_pipeline_kpis (
  Run Layer,
  Run Status,
  Source,
  Total Runs COMMENT 'Total pipeline stage executions',
  Failed Runs COMMENT 'Failed stage executions',
  Rows Read,
  Rows Merged,
  Rows Quarantined,
  Rows Rescued,
  Avg Duration Seconds)
COMMENT 'Pipeline run KPIs for the MDD platform (runs, throughput, failures)'
WITH METRICS
LANGUAGE YAML
AS
$$
version: 1.1

source: mdd_platform.ops.v_pipeline_runs

comment: "Pipeline run KPIs for the MDD platform (runs, throughput, failures)"

dimensions:
  - name: Run Layer
    expr: layer

  - name: Run Status
    expr: status

  - name: Source
    expr: source_name

measures:
  - name: Total Runs
    expr: COUNT(1)
    comment: Total pipeline stage executions

  - name: Failed Runs
    expr: SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END)
    comment: Failed stage executions

  - name: Rows Read
    expr: SUM(rows_read)

  - name: Rows Merged
    expr: SUM(rows_merged)

  - name: Rows Quarantined
    expr: SUM(rows_quarantined)

  - name: Rows Rescued
    expr: SUM(rows_rescued)

  - name: Avg Duration Seconds
    expr: AVG(duration_seconds)
$$

