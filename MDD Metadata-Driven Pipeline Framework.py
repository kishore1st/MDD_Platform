# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,Architecture Overview
# MAGIC %md
# MAGIC # Metadata-Driven Pipeline Framework (MDD)
# MAGIC
# MAGIC **Flow (per pipeline run):** `Control table (active sources) → Auto Loader Reader (cloudFiles + _rescued_data) → Bronze Delta → Quality Rules Engine → Quarantine (failures) + Silver (SCD1/SCD2 MERGE on business keys) → Gold (config-driven aggregate marts, exact-replace MERGE on grain) → Audit & Observability`
# MAGIC
# MAGIC **Off-run:** `YAML configs (UC Volume) → MDD Config Loader job → control table + PII governance (masks + tags)` — runs when configs or table schemas change, not on every pipeline run.
# MAGIC
# MAGIC ## Assets
# MAGIC - **Config volume:** `/Volumes/mdd_platform/config/config_files` — one YAML per source (schema, business keys, PII columns, quality rules)
# MAGIC - **Landing volume:** `/Volumes/mdd_platform/landing/source_files/<source_name>/` — incoming CSV files
# MAGIC - **Checkpoints:** `/Volumes/mdd_platform/config/checkpoints/<source_name>` — Auto Loader state (incremental)
# MAGIC - **Control table:** `mdd_platform.config.pipeline_configs` (active flag drives which sources run)
# MAGIC - **Gold control table:** `mdd_platform.config.gold_configs` — one row per gold entity (YAMLs with a top-level `entity` key: sources with joins, grain, measures, derived columns)
# MAGIC - **Gold tables:** `mdd_platform.gold.<entity>` — derived, rebuildable aggregate marts; Stage 4b creates the schema + typed tables defensively
# MAGIC - **Config loader:** `MDD Config Loader` notebook/job — loads YAMLs into the control table and applies PII governance; runs on config/schema change, not per pipeline run
# MAGIC - **Audit tables:** `mdd_platform.audit.run_log`, `audit.dq_metrics`, `audit.silver_watermarks`
# MAGIC
# MAGIC ## YAML template
# MAGIC ```yaml
# MAGIC source_name: src_001_customers
# MAGIC source_path: /Volumes/mdd_platform/landing/source_files/src_001_customers
# MAGIC format: csv                 # csv (default) | xlsx/xls | json | xml | parquet - batch path dispatches PER FILE by extension, folders may mix formats (options: sheet_name, data_address, header_rows, multiline, row_tag)
# MAGIC options: {header: 'true', delimiter: 'auto'}   # 'auto' = per-file sniff (, | ; tab); fixed values like '|' also work
# MAGIC columns: [{name: customer_id}, ...]
# MAGIC business_keys: [customer_id]
# MAGIC pii_columns: {email: email, phone: phone}
# MAGIC quality_rules:
# MAGIC - {name: id_not_null, rule: not_null, column: customer_id}
# MAGIC - {name: email_format, rule: regex, column: email, pattern: '^...$'}
# MAGIC - {name: amount_range, rule: range, column: amount, min: 0.0, max: 100000.0}
# MAGIC - {name: status_allowed, rule: allowed, column: status, values: [pending, shipped]}
# MAGIC ```
# MAGIC
# MAGIC Run stages 1→5 in order. Add a new source by dropping a YAML config + a source folder and running the Config Loader job (new sources start active); no code changes needed.
# MAGIC
# MAGIC **Gold:** add a new gold aggregate by dropping a gold YAML into `config_files/gold/` and running the Config Loader job — Stage 4b builds `mdd_platform.gold.<entity>` on the next pipeline run; no code changes needed. Option surface: silver `sources` with `join` conditions (optional SCD2 `as_of` point-in-time) and per-source `exclude` columns; pre-aggregation `transformations` (whitelisted expressions, typed, referenced as `alias.column`); `grain`; structured `measures` with declared types; whitelisted `derived` expressions; `pii_columns` (tags + read-time masks on gold outputs); `table_options` (`cluster_by` — defaults to the first two grain keys — plus Delta `properties`); `history`: `none`/`scd1` (current-state upsert, default) | `snapshot` (append-only per-run `<entity>__history`) | `scd2` (versioned rows `_valid_from`/`_valid_to`/`_is_current` in the table). `refresh: full`. Changed outputs rebuild the target automatically (gold is derived and rebuildable). AI readiness is enforced by the loader: table + per-column descriptions (table/column COMMENTs), `tags` (table and column TAGS), `primary_key` (NOT NULL grain + informational PRIMARY KEY) — metadata applied best-effort each run. Each run also regenerates a semantic model metric view `gold.<entity>_metrics` (dimensions = grain, measures = config aggregations, derived ratios via MEASURE(), SCD2 sources read current rows only).

# COMMAND ----------

# DBTITLE 1,Stage 1 — Bootstrap (framework tables + active-config reader)
import json, datetime
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType
from pyspark.sql.window import Window

# Catalog: bundle variable — the orchestration job passes catalog_name as a task parameter
# (default mdd_platform keeps interactive runs in the source workspace working).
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
CKPT_VOL = f"/Volumes/{CAT}/{SCHEMAS['config']}/checkpoints"

# Optional single-source mode (used by the on-demand runbook; empty = all active sources)
dbutils.widgets.text("source_name", "", "Process only this source (optional)")
SOURCE_PARAM = dbutils.widgets.get("source_name").strip()

# Optional transformation backfill (on-demand runbook mode): recompute silver
# transformation columns for EXISTING rows from the source fields already stored
# in silver. Empty (default) = normal incremental run only.
dbutils.widgets.text("backfill_transforms", "", "true = backfill transformations for existing silver rows")
BACKFILL_TRANSFORMS = dbutils.widgets.get("backfill_transforms").strip().lower() in ("true", "yes", "1", "all")

def ensure_framework_tables():
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {S_CONFIG}.pipeline_configs (
      source_name STRING, config STRING, business_keys STRING, pii_columns STRING,
      quality_rules STRING, file_path STRING, active BOOLEAN, last_loaded_ts TIMESTAMP)""")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {S_AUDIT}.run_log (
      run_id STRING, source_name STRING, layer STRING, status STRING, rows_read BIGINT,
      rows_written BIGINT, rows_rescued BIGINT, rows_quarantined BIGINT, rows_merged BIGINT,
      error_message STRING, start_ts TIMESTAMP, end_ts TIMESTAMP, file_name STRING)""")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {S_AUDIT}.silver_watermarks (
      source_name STRING, last_processed_ingest_ts TIMESTAMP)""")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {S_AUDIT}.dq_metrics (
      run_id STRING, source_name STRING, rule_name STRING, passed_rows BIGINT, failed_rows BIGINT, run_ts TIMESTAMP)""")

# NOTE: YAML loading lives in the "MDD Config Loader" notebook/job (which also owns PII
# governance) — this framework only READS the control table via get_active_configs() below.
# The active flag is deliberately never flipped back by reloads: sources deactivated in the
# control table stay inactive; new YAMLs start active.

def get_active_configs():
    cfgs = [json.loads(r["config"]) for r in spark.sql(
        f"SELECT config FROM {S_CONFIG}.pipeline_configs WHERE active=true ORDER BY source_name").collect()]
    if SOURCE_PARAM:
        cfgs = [c for c in cfgs if c["source_name"] == SOURCE_PARAM]
        if not cfgs:
            raise ValueError(f"source_name '{SOURCE_PARAM}' not found or inactive in {S_CONFIG}.pipeline_configs")
    return cfgs

ensure_framework_tables()  # idempotent CREATE IF NOT EXISTS — bootstraps framework tables on a fresh environment
print("active sources:", spark.sql(f"SELECT count(*) FROM {S_CONFIG}.pipeline_configs WHERE active").collect()[0][0],
      "| source filter:", SOURCE_PARAM or "none (all)")

# COMMAND ----------

# DBTITLE 1,Stage 2 — Bronze Ingestion (Auto Loader + rescue)
def _q(s): return "'" + str(s).replace("'", "''") + "'"

def bronze_target(cfg):
    b = cfg.get("bronze") or {}
    return b.get("target_table", f"{S_BRONZE}.{cfg['source_name']}")

def create_bronze_table(cfg, bronze_tbl):
    b = cfg.get("bronze") or {}
    cols = ", ".join(f"`{c['name']}` STRING" + (f" COMMENT {_q(c['comment'])}" if c.get("comment") else "")
                     for c in cfg["columns"])
    ddl = (f"CREATE TABLE IF NOT EXISTS {bronze_tbl} (\n      {cols}, _rescued_data STRING, "
           "_source_file STRING, _file_mtime TIMESTAMP, _ingest_ts TIMESTAMP, _batch_id STRING, _row_hash BIGINT")
    if "_ingest_date" in (b.get("partition_by") or []):
        ddl += ",\n      _ingest_date DATE GENERATED ALWAYS AS (CAST(_ingest_ts AS DATE))"
    ddl += ")"
    if b.get("partition_by"):
        ddl += f"\n      PARTITIONED BY ({', '.join(b['partition_by'])})"
    if b.get("comment") or cfg.get("description"):
        ddl += f"\n      COMMENT {_q(b.get('comment') or cfg['description'])}"
    if b.get("table_properties"):
        props = ", ".join(f"{_q(k)} = {_q(v)}" for k, v in b["table_properties"].items())
        ddl += f"\n      TBLPROPERTIES ({props})"
    spark.sql(ddl)

def write_bronze(bdf, batch_id, cfg, bronze_tbl, run_id, start_ts):
    bdf = (bdf.withColumn("_ingest_ts", F.current_timestamp())
              .withColumn("_batch_id", F.lit(str(batch_id)))
              .withColumn("_row_hash",
                  F.xxhash64(F.concat_ws("||", *[F.col(f"`{c['name']}`") for c in cfg["columns"]]))))
    bdf.write.format("delta").mode("append").option("mergeSchema", "false").saveAsTable(bronze_tbl)
    # single-pass fix: one scan computes total + rescued (was: two separate counts)
    file_aggs = (spark.table(bronze_tbl).filter(F.col("_batch_id") == str(batch_id))
        .groupBy(F.coalesce(F.col("_source_file"), F.lit("(unknown)")).alias("f"))
        .agg(F.count(F.lit(1)).alias("n"),
             F.sum(F.when(F.col("_rescued_data").isNotNull(), 1).otherwise(0)).alias("r"))
        .collect())
    total = sum(a["n"] for a in file_aggs)
    rescued = sum((a["r"] or 0) for a in file_aggs)
    ex = (cfg.get("bronze") or {}).get("exception_rules") or {}
    warn = None
    if ex.get("max_rescued_pct") is not None and total:
        pct = 100.0 * rescued / total
        if pct > float(ex["max_rescued_pct"]):
            if (ex.get("on_exceed") or "warn").lower() == "fail":
                raise Exception(f"bronze exception rule tripped: rescued {pct:.1f}% > max_rescued_pct "
                                f"{ex['max_rescued_pct']}% for {cfg['source_name']}")
            warn = f"rescued {pct:.1f}% exceeds max_rescued_pct {ex['max_rescued_pct']}%"
    # per-file grain: one run_log row per source file processed in this batch (file_name)
    for a in file_aggs:
        spark.sql(f"""INSERT INTO {S_AUDIT}.run_log
          (run_id, source_name, layer, status, rows_read, rows_written, rows_rescued,
           rows_quarantined, rows_merged, error_message, start_ts, end_ts, file_name)
          VALUES ('{run_id}', '{cfg['source_name']}', 'bronze', 'success', {a['n']}, {a['n']},
          {a['r'] or 0}, NULL, NULL, {('NULL' if warn is None else _q(warn))}, timestamp'{start_ts}', current_timestamp(), {_q(a['f'])})""")

DELIM_CANDIDATES = [",", "|", ";", "\t"]

def header_contract_match(header, delimiter, contract_columns):
    """PURE header-contract matcher (unit-tested in tests/test_header_guard.py): compares
    the file's header tokens to the contract column NAMES as a case-insensitive,
    position-independent SET. Returns (pct, matched_columns, header_tokens) where
    pct = distinct matching tokens as % of contract columns (100.0 on an empty
    contract). Kept pure and side-effect-free so CI can test the exact guard math
    the ingestion path uses (extracted from ingest_bronze_auto; behavior identical)."""
    toks = [t.strip().strip('"').strip("'").lower() for t in header.split(delimiter)] if header else []
    want = list(contract_columns or [])
    want_l = {c.lower() for c in want}
    pct = (100.0 * len({t for t in toks if t in want_l}) / len(want_l)) if want_l else 100.0
    matched = [c for c in want if c.lower() in set(toks)]
    return pct, matched, toks

def sniff_delimiter(path):
    """Pick the delimiter from the file's header line - column names never contain data
    delimiters, so counting the header alone can't be fooled by values like 'Doe, John'.
    Returns (delimiter, header_line); the CALLER detects a trailing delimiter by comparing
    the header's delimiter count with the configured column count - a whitespace-based
    endswith test would miss tab-delimited files (rstrip() strips the tab itself)."""
    try:
        header = dbutils.fs.head(path, 4096).splitlines()[0]
    except Exception:
        return ",", ""
    counts = {d: header.count(d) for d in DELIM_CANDIDATES}
    d, n = max(counts.items(), key=lambda kv: kv[1])
    if n == 0:
        return ",", ""
    return d, header

def landing_files(dir_path):
    """List non-directory files under a landing path. On serverless, dbutils FileInfo
    exposes isDir as a METHOD (the bound-method object is always truthy, so
    `not f.isDir` silently drops every file) and ls paths carry a dbfs: prefix while
    bronze _source_file provenance uses /Volumes/... - normalize both."""
    out = []
    for f in dbutils.fs.ls(dir_path):
        is_dir = getattr(f, "isDir", False)
        if callable(is_dir):
            is_dir = is_dir()
        path = f.path[5:] if f.path.startswith("dbfs:") else f.path
        if not bool(is_dir) and not path.endswith("/"):
            out.append({"path": path, "modificationTime": f.modificationTime})
    return out

def read_excel_file(path, cfg):
    """Excel (xlsx/xls) adapter - NATIVE built-in Excel reader (DBR 17.1+, verified on
    serverless compute): distributed, no external libraries, no driver-side size limits.
    Reads the configured sheet (options.sheet_name, default first sheet; or
    options.data_address for a range like Sheet1!A3:E50, which wins over sheet_name;
    options.header_rows, default 1) and aligns to the YAML columns by name - extra
    Excel columns are ignored, missing ones become NULL (silver DQ catches them).
    Every cell is cast to the bronze STRING contract: money via its declared
    decimal(p,s) (exact - no IEEE float artifacts), datetime cells via date_format
    with the column's YAML date format (identical to the equivalent CSV feed), and
    text date cells pass through raw so silver's format-aware parse handles them.
    try_cast keeps malformed cells NULL instead of failing the run - Excel has no
    corrupt-record rescue, silver DQ is the net. Declare decimal(p,s) for numeric
    columns in the YAML: string/absent types stringify inferred numerics raw (Excel
    IEEE artifacts possible, e.g. '75.70999999999999')."""
    opts = dict(cfg.get("options") or {})
    reader = (spark.read.format("excel")
              .option("headerRows", int(opts.get("header_rows", 1))))
    addr = opts.get("data_address") or opts.get("sheet_name")
    if addr:
        reader = reader.option("dataAddress", str(addr))
    edf = reader.load(path)
    return to_bronze_contract(edf, cfg, path)

def to_bronze_contract(edf, cfg, path):
    """Shared typed-DataFrame -> bronze STRING-contract projection (Excel + Parquet
    adapters): aligns to the YAML columns by name - extra source columns ignored,
    missing ones NULL (silver DQ catches them) - and casts every cell per its YAML
    type: money via declared decimal(p,s) (exact, no IEEE float artifacts), datetime
    cells via date_format with the column's YAML date format (identical to the
    equivalent CSV feed), text date cells pass through raw for silver's format-aware
    parse. try_cast keeps malformed cells NULL instead of failing the run."""
    col_names = [c["name"] for c in cfg["columns"]]
    present = set(edf.columns)
    missing = [c for c in col_names if c not in present]
    if len(missing) > len(col_names) // 2:
        raise Exception(f"{path}: source columns {edf.columns[:12]} do not match the configured "
                        f"columns (missing: {missing[:12]}) - check the source's headers/keys vs the YAML columns")
    exprs = []
    for c in cfg["columns"]:
        n, typ = c["name"], str(c.get("type") or "string").lower()
        if n not in present:
            exprs.append(F.lit(None).cast("string").alias(n))
        elif typ.startswith("decimal"):
            # malformed decimal types usually come from unquoted YAML flow mappings: the
            # comma in decimal(12,2) acts as a flow separator and the type arrives as
            # 'decimal(12' - fail loudly with the fix instead of generating broken SQL
            if not (typ.rstrip().endswith(")") and "," in typ):
                raise Exception(f"{path}: column {n}: malformed decimal type {typ!r} - quote "
                                f"types containing commas in the YAML (type: 'decimal(12,2)')")
            exprs.append(F.expr(f"try_cast(`{n}` AS {typ.upper()})").cast("string").alias(n))
        elif typ in ("date", "timestamp") and c.get("format"):
            # typed cells -> YAML date format; text date cells fall through raw for silver's parse
            exprs.append(F.coalesce(
                F.expr(f"date_format(try_cast(`{n}` AS TIMESTAMP), '{c['format']}')"),
                F.col(n).cast("string")).alias(n))
        else:
            exprs.append(F.col(n).cast("string").alias(n))
    return edf.select(*exprs).withColumn("_rescued_data", F.lit(None).cast("string"))

def _file_head(path, n=4096):
    try:
        h = dbutils.fs.head(path, n)
        return h.decode() if isinstance(h, bytes) else h
    except Exception:
        return None

def _json_multiline_guess(path, opts):
    """Per-file multiline auto-detection: leading '[' = JSON array (multiLine
    true); leading '{' with a '{' on the next non-empty line = JSONL (false);
    a single pretty-printed object = true. options.multiline (legacy) is only
    the fallback when the head bytes are unreadable or indeterminate."""
    fb = str(opts.get("multiline", "false")).lower() == "true"
    head = _file_head(path)
    if head is None:
        return fb
    lines = [l.strip() for l in head.split("\n") if l.strip()]
    if not lines:
        return fb
    if lines[0].startswith("["):
        return True
    if lines[0].startswith("{"):
        if len(lines) > 1 and lines[1].startswith("{"):
            return False
        return True
    return fb

def read_json_file(path, cfg, schema):
    """JSON adapter (native reader, verified on serverless): flat JSON objects whose
    keys match the YAML columns (the 'header' concept - extra keys ignored, missing
    keys NULL). Explicit all-STRING schema + PERMISSIVE + columnNameOfCorruptRecord
    _rescued_data: malformed records land in _rescued_data and follow the
    rescued=bad record policy (quarantine), identical to CSV.

    multiline is AUTO-DETECTED per file (options.multiline is only a legacy
    fallback): a leading '[' (compact or pretty JSON array) reads multiLine=true;
    a leading '{' followed by another '{' line reads as JSONL (one object per
    line, also .jsonl/.ndjson); a single pretty-printed object reads
    multiLine=true. A safety retry with the opposite mode fires when the chosen
    mode yields ZERO valid (non-rescued) rows - no format needs YAML edits."""
    opts = dict(cfg.get("options") or {})
    def _read(ml):
        return (spark.read.schema(schema)
                .option("mode", "PERMISSIVE")
                .option("columnNameOfCorruptRecord", "_rescued_data")
                .option("multiLine", str(ml).lower())
                .json(path))
    # NOTE: a query whose FILTER PREDICATE references only the corrupt-record
    # column is forbidden by Spark (UNSUPPORTED_FEATURE.QUERY_ONLY_CORRUPT_
    # RECORD_COLUMN) - even with other columns in the projection. The probe
    # therefore puts a real column INTO the predicate alongside _rescued_data
    # (verified working on serverless; the deprecated df.cache() workaround also
    # hits the UC temp-schema quota - never cache() a JSON read here).
    def _has_valid(d):
        real = [c for c in d.columns if c != "_rescued_data"]
        if not real:
            return True
        cond = F.col("_rescued_data").isNull() & F.col(real[0]).isNotNull()
        return d.filter(cond).limit(1).count() > 0
    ml = _json_multiline_guess(path, opts)
    df = _read(ml)
    if not _has_valid(df):
        alt = _read(not ml)
        if _has_valid(alt):
            return alt
    return df

def _xml_rowtag_guess(path):
    """row_tag fallback: the ROOT element's FIRST CHILD name (the common flat
    <root><row>...</row>...</root> structure). Nested hierarchies still need the
    explicit options.row_tag - the guess is only a safety net for XML drops into
    a source whose YAML never anticipated them."""
    import re as _re
    head = _file_head(path)
    if head is None:
        return None
    tags = _re.findall(r"<([A-Za-z_][\w.-]*)[ >/]", head)
    return tags[1] if len(tags) >= 2 else None

def read_xml_file(path, cfg, schema):
    """XML adapter (native spark-xml on the serverless classpath, verified): flat
    child elements per row. Requires options.row_tag - the repeating element name
    (e.g. row_tag: claim for <claims><claim>...</claim></claims>) - when absent,
    falls back to the root element's first child name (flat <root><row> XML).
    Explicit all-STRING schema + PERMISSIVE + columnNameOfCorruptRecord
    _rescued_data: malformed records follow the rescued=bad record policy,
    identical to CSV/JSON."""
    opts = dict(cfg.get("options") or {})
    tag = opts.get("row_tag") or _xml_rowtag_guess(path)
    if not tag:
        raise Exception(f"{path}: XML files need options.row_tag - the repeating row "
                        f"element (e.g. row_tag: claim) - and the root element has no "
                        f"discernible first child to fall back to")
    return (spark.read.format("xml").schema(schema)
            .option("rowTag", str(tag))
            .option("mode", "PERMISSIVE")
            .option("columnNameOfCorruptRecord", "_rescued_data")
            .load(path))

def read_parquet_file(path, cfg):
    """Parquet adapter (native reader): self-describing typed columns, projected to
    the YAML columns by name and normalized by to_bronze_contract - identical
    stringification to the Excel adapter (declared decimal(p,s) exact, YAML date
    format for dates). Single parquet FILE drops (multi-file parquet folders are not
    landing files). No rescue concept - schema is valid by construction, silver DQ
    is the net."""
    return to_bronze_contract(spark.read.parquet(path), cfg, path)

def ingest_bronze_auto(cfg, run_id):
    """Batch provenance path - incrementality comes from bronze _source_file: files
    already present in bronze are skipped, so this coexists with files previously
    ingested by the Auto Loader path; everything downstream is identical (_row_hash,
    per-file run_log, DQ, quarantine, silver MERGE). One source folder may MIX file
    formats with the same header/columns - each new file is dispatched by extension:
    .csv (per-file delimiter sniff, full CSV batch reader, header + quoting honored,
    PERMISSIVE + _rescued_data; needs options.delimiter 'auto'), .xlsx/.xls (native
    built-in Excel reader via read_excel_file), .json/.jsonl/.ndjson (native reader,
    PERMISSIVE + _rescued_data, via read_json_file), .xml (native spark-xml with
    options.row_tag, via read_xml_file), .parquet (native reader + shared
    normalization, via read_parquet_file). All adapters emit the same bronze STRING
    contract, so _row_hash dedup and the silver MERGE work ACROSS formats - the same
    record delivered once as CSV, once as Excel and once as JSON resolves to a single
    silver row (latest _ingest_ts/_file_mtime wins). Unknown extensions fail loudly."""
    start_ts = datetime.datetime.now()
    src, tbl = cfg["source_name"], bronze_target(cfg)
    create_bronze_table(cfg, tbl)
    schema = StructType([StructField(c["name"], StringType()) for c in cfg["columns"]]
                        + [StructField("_rescued_data", StringType())])
    seen = {r["_source_file"] for r in spark.table(tbl).select("_source_file").distinct().collect()}
    new_files = [f for f in landing_files(cfg["source_path"]) if f["path"] not in seen]
    if not new_files:
        return
    opts = dict(cfg.get("options") or {})
    opts.pop("delimiter", None)
    frames = []
    n_cols = len(cfg["columns"])
    for f in new_files:
        # universal per-file dispatch by extension: one wrapper understands the incoming
        # file type and hands it to the matching adapter - all adapters emit the same
        # bronze STRING contract, so ONE source folder may mix csv/xlsx/xls/json/xml/
        # parquet files with the same header/columns. Unknown extensions fail loudly
        # (whitelisted types only) instead of being blindly parsed as CSV.
        ext = "." + f["path"].rsplit(".", 1)[-1].lower() if "." in f["path"] else ""
        prov = (lambda df: df
                .withColumn("_source_file", F.lit(f["path"]))
                .withColumn("_file_mtime", F.lit(datetime.datetime.fromtimestamp(f["modificationTime"] / 1000.0))))
        if ext in (".xlsx", ".xls"):
            frames.append(prov(read_excel_file(f["path"], cfg)))
            continue
        if ext in (".json", ".jsonl", ".ndjson"):
            frames.append(prov(read_json_file(f["path"], cfg, schema)))
            continue
        if ext == ".xml":
            frames.append(prov(read_xml_file(f["path"], cfg, schema)))
            continue
        if ext == ".parquet":
            frames.append(prov(read_parquet_file(f["path"], cfg)))
            continue
        if ext != ".csv":
            raise Exception(f"{f['path']}: unsupported file type {ext or '(no extension)'} - "
                            f"whitelisted: .csv .xlsx .xls .json .jsonl .ndjson .xml .parquet")
        d, header = sniff_delimiter(f["path"])
        # ---- header verification wrapper (one 4KB head read; saves the full parse) ----
        # A wrong file dropped in the folder (different feed/source) would otherwise be
        # fully parsed only to rescue most rows - compute burned for garbage. The
        # wrapper compares the header tokens to the contract column NAMES as a
        # case-insensitive, position-independent SET: match below threshold
        # (bronze.exception_rules.min_header_match_pct, default 75) stops the file
        # BEFORE parsing - a failed run_log row, zero bronze work, and the source's
        # OTHER files still process. At/above threshold the CSV read is NAME-ALIGNED
        # (same semantics as Excel/JSON/XML): contract columns map by header name,
        # columns absent from the header become NULL, extra header columns are
        # ignored - so a shuffled-but-matching header maps correctly instead of the
        # legacy positional mis-mapping. Headerless files keep the positional read.
        ex2 = (cfg.get("bronze") or {}).get("exception_rules") or {}
        thr = float(ex2.get("min_header_match_pct", 75.0))
        want = [c["name"] for c in cfg["columns"]]
        pct, matched_cols, toks = header_contract_match(header, d, want)
        if toks and pct < thr:
            _msg = (f"[HEADER_MISMATCH] header match {pct:.1f}% < min_header_match_pct "
                    f"{thr:.1f}% - file rejected BEFORE parsing (no compute spent on it). "
                    f"Contract columns: {", ".join(want)}. "
                    f"Matched: {", ".join(matched_cols) if matched_cols else "(none)"}. "
                    f"File header: {header[:400]}. Remove the file or fix its header.")
            spark.sql(f"""INSERT INTO {S_AUDIT}.run_log
              (run_id, source_name, layer, status, rows_read, rows_written, rows_rescued,
               rows_quarantined, rows_merged, error_message, start_ts, end_ts, file_name)
              VALUES ('{run_id}', '{cfg["source_name"]}', 'bronze', 'failed', NULL, NULL, NULL,
              NULL, NULL, {_q(_msg)}, timestamp'{start_ts}', current_timestamp(), {_q(f["path"])})""")
            # structured forensic record for future-proof alerting/analytics. Best-effort:
            # the enriched run_log row above already carries every fact, so a DDL or
            # permission failure here must never break ingestion.
            try:
                spark.sql(f"""CREATE TABLE IF NOT EXISTS {S_AUDIT}.header_mismatches (
                    run_id STRING, source_name STRING, file_name STRING, file_header STRING,
                    matched_columns STRING, contract_columns STRING, match_pct DOUBLE,
                    threshold_pct DOUBLE, rejected_ts TIMESTAMP)""")
                spark.sql(f"""INSERT INTO {S_AUDIT}.header_mismatches
                  VALUES ('{run_id}', '{cfg["source_name"]}', {_q(f["path"])}, {_q(header[:4000])},
                  {_q(", ".join(matched_cols))}, {_q(", ".join(want))}, {pct}, {thr},
                  current_timestamp())""")
            except Exception as _he:
                pass
            continue
        if toks:
            # name-aligned read: generic positional columns sized to the ACTUAL header
            # width, then projected to the contract BY NAME. A vendor trailing
            # delimiter is just one extra (ignored) generic column, so the old
            # _trailing_pad special case is unnecessary; rows wider than the header
            # still rescue. Missing contract columns -> NULL (silver DQ catches).
            gen = StructType([StructField(f"c_{i}", StringType()) for i in range(len(toks))]
                             + [StructField("_rescued_data", StringType())])
            reader = (spark.read.format("csv").schema(gen)
                      .option("mode", "PERMISSIVE")
                      .option("columnNameOfCorruptRecord", "_rescued_data")
                      .option("header", "true")
                      .option("delimiter", d))
            for k, v in opts.items():
                reader = reader.option(k, v)
            fdf = reader.load(f["path"])
            idx = {}
            for i, t in enumerate(toks):
                idx.setdefault(t, i)
            picks = [F.col(f"c_{idx[c['name'].lower()]}").alias(c["name"])
                     for c in cfg["columns"] if c["name"].lower() in idx]
            picks += [F.lit(None).cast("string").alias(c["name"])
                      for c in cfg["columns"] if c["name"].lower() not in idx]
            fdf = fdf.select(*picks, "_rescued_data")
        else:
            # legacy positional read for headerless files: contract order assumed
            reader = (spark.read.format("csv").schema(schema)
                      .option("mode", "PERMISSIVE")
                      .option("columnNameOfCorruptRecord", "_rescued_data")
                      .option("header", "true")
                      .option("delimiter", d))
            for k, v in opts.items():
                reader = reader.option(k, v)
            fdf = reader.load(f["path"])
        frames.append(fdf
                      .withColumn("_source_file", F.lit(f["path"]))
                      .withColumn("_file_mtime", F.lit(datetime.datetime.fromtimestamp(f["modificationTime"] / 1000.0))))
    if not frames:
        # every candidate file was rejected pre-parse (e.g. HEADER_MISMATCH) - each
        # rejection is already logged per file; nothing to write, source run ends clean
        return
    bdf = frames[0]
    for fr in frames[1:]:
        bdf = bdf.unionByName(fr)
    write_bronze(bdf, f"{run_id}_auto", cfg, tbl, run_id, start_ts)

def ingest_bronze(cfg, run_id):
    """Auto Loader (cloudFiles) per source: PERMISSIVE mode, _rescued_data for schema drift,
    checkpointed, availableNow trigger -> incremental batch-style processing.
    Captures _metadata.file_modification_time as _file_mtime — the recency signal for silver
    dedup (current_timestamp() is pinned per microbatch, so _ingest_ts alone can tie) — and
    _metadata.file_path as _source_file for file-level provenance (which file each record and
    each quarantined bad record came from)."""
    start_ts = datetime.datetime.now()
    src, tbl = cfg["source_name"], bronze_target(cfg)
    create_bronze_table(cfg, tbl)
    schema = StructType([StructField(c["name"], StringType()) for c in cfg["columns"]])
    reader = (spark.readStream.format("cloudFiles").schema(schema)
        .option("cloudFiles.format", cfg["format"])
        .option("cloudFiles.schemaEvolutionMode", "rescue")
        .option("mode", "PERMISSIVE")
        .option("rescuedDataColumn", "_rescued_data")
        .option("enforceSchema", "false"))
    for k, v in dict(cfg.get("options", {})).items():
        reader = reader.option(k, v)
    df_src = (reader.load(cfg["source_path"])
        .select("*", F.col("_metadata.file_modification_time").alias("_file_mtime"),
                F.col("_metadata.file_path").alias("_source_file")))
    q = (df_src.writeStream
        .foreachBatch(lambda bdf, bid: write_bronze(bdf, bid, cfg, tbl, run_id, start_ts))
        .option("checkpointLocation", f"{CKPT_VOL}/{src}")
        .trigger(availableNow=True).queryName(f"bronze_{src}").start())
    q.awaitTermination()

run_id = "run_" + datetime.datetime.now().strftime("%Y%m%d%H%M%S")
import time; t0 = time.time()
for cfg in get_active_configs():
    try:
        if str(cfg.get("source_type") or "files").lower() == "database":
            # source_type: database — bronze.<source> is written directly by a Lakeflow
            # Connect managed pipeline (CDC); the framework's file ingestion is skipped
            # and Stage 3 consumes the connector table through the standard contract.
            print(f"{cfg['source_name']}: bronze skipped (source_type: database - Lakeflow Connect owns the bronze table)")
            continue
        fmt = str(cfg.get("format") or "csv").lower()
        if fmt in ("xlsx", "xls", "json", "xml", "parquet") or str((cfg.get("options") or {}).get("delimiter", ",")).lower() == "auto":
            # non-CSV formats and 'auto' delimiter sources ride the batch provenance
            # path, which dispatches per file by extension (csv/xlsx/xls/json/xml/
            # parquet adapters); 'auto' keeps its per-file CSV delimiter sniff
            ingest_bronze_auto(cfg, run_id)
        else:
            ingest_bronze(cfg, run_id)
    except Exception as e:
        spark.sql(f"""INSERT INTO {S_AUDIT}.run_log (run_id, source_name, layer, status,
          rows_read, rows_written, rows_rescued, rows_quarantined, rows_merged, error_message, start_ts, end_ts)
          VALUES ('{run_id}', '{cfg['source_name']}', 'bronze', 'failed',
          NULL, NULL, NULL, NULL, NULL, '{str(e).replace("'", "''")[:4000]}', current_timestamp(), current_timestamp())""")
print(f"bronze done in {(time.time()-t0):.0f}s")

# COMMAND ----------

# DBTITLE 1,Stage 3 — Quality Rules + Quarantine + Silver MERGE
def rule_expr(rule):
    """YAML rule -> Spark boolean expression. try_cast: malformed numerics fail the rule
    (quarantine) instead of crashing. range/allowed PASS NULL and empty values -
    not_null is the explicit presence gate (nullable column + range rule no longer
    quarantines its own NULLs)."""
    c = F.col(f"`{rule['column']}`")
    if rule["rule"] == "not_null":
        return c.isNotNull() & (F.length(F.trim(c)) > 0)
    if rule["rule"] == "regex":
        return c.rlike(rule["pattern"])
    if rule["rule"] == "range":
        # NULL / empty PASS (declare not_null to enforce presence) - a nullable column
        # with a range rule must not quarantine its own NULLs. Malformed non-null
        # values still fail: try_cast yields NULL while the raw value is non-empty.
        d = F.expr(f"try_cast(`{rule['column']}` as double)")
        missing = c.isNull() | (F.length(F.trim(c)) == 0)
        return missing | (d.isNotNull() & (d >= F.lit(rule["min"])) & (d <= F.lit(rule["max"])))
    if rule["rule"] == "allowed":
        # NULL / empty PASS - not_null is the explicit presence gate
        missing = c.isNull() | (F.length(F.trim(c)) == 0)
        return missing | c.isin(rule["values"])
    raise ValueError(f"unknown rule {rule['rule']}")

def get_watermark(src):
    r = spark.sql(f"SELECT max(last_processed_ingest_ts) w FROM {S_AUDIT}.silver_watermarks WHERE source_name='{src}'").collect()[0]["w"]
    return r if r else datetime.datetime(1900, 1, 1)

def silver_target(cfg):
    s = cfg.get("silver") or {}
    return s.get("target_table", f"{S_SILVER}.{cfg['source_name']}")

def silver_dedup_keys(cfg):
    s = cfg.get("silver") or {}
    return s.get("business_keys", cfg["business_keys"])

def silver_merge_keys(cfg):
    s = cfg.get("silver") or {}
    return s.get("merge_keys", silver_dedup_keys(cfg))

def silver_transformations(cfg):
    """YAML silver.transformations: list of {column, type, comment, expr} - lightweight derived
    columns (casting / arithmetic / string ops / regex) evaluated on raw bronze values AFTER the
    quality rules (rules validate the input; transformations shape the output). Targets live in
    silver + SCD2 history ONLY - never bronze, never _row_hash (hash stays the raw bronze hash,
    carried unchanged, so identical re-deliveries still skip and SCD2 stays idempotent)."""
    return (cfg.get("silver") or {}).get("transformations") or []

def transform_cols_ddl(cfg):
    return ", ".join(f"`{t['column']}` {(t.get('type') or 'STRING').upper()}"
                     + (f" COMMENT {_q(t['comment'])}" if t.get("comment") else "")
                     for t in silver_transformations(cfg))

def transform_selects(cfg):
    """Cast each expression result to its declared type so view values always match the DDL."""
    return [F.expr(f"cast(({t['expr']}) as {(t.get('type') or 'STRING').upper()})").alias(t["column"])
            for t in silver_transformations(cfg)]

def silver_excluded(cfg):
    """YAML silver.exclude_columns: raw config columns NOT written to silver/SCD2 history
    (e.g. full_name once a split transformation produces first_name/last_name). They stay in
    bronze (raw), quarantine (raw), and the _row_hash inputs — so changes to an excluded column
    still change the carried hash and still trigger a silver update."""
    return set((cfg.get("silver") or {}).get("exclude_columns") or [])

def col_type(c):
    t = (c.get("type") or "STRING").upper()
    return f"VARCHAR({int(c['length'])})" if (t == "STRING" and c.get("length")) else t

def col_cast(c):
    if (c.get("format") or "").strip() and (c.get("type") or "").lower() == "date":
        # Non-ISO source dates (e.g. d/M/yyyy): parse with the declared pattern instead of
        # plain cast, which errors on them. try_to_date yields NULL for unparsable values
        # (e.g. 'NA', '') — clean NULLs in silver rather than a crashed MERGE. Use lenient
        # pattern letters (d/M, not dd/MM) so single-digit days/months also parse.
        return f"cast(try_to_date(`{c['name']}`, {_q(c['format'])}) as {col_type(c)}) as `{c['name']}`"
    return f"cast(`{c['name']}` as {col_type(c)}) as `{c['name']}`"

def process_silver(cfg, run_id):
    """Incremental: bronze rows past watermark -> evaluate rules -> failures to quarantine,
    passers deduped on business keys -> MERGE (SCD1) into silver."""
    start_ts = datetime.datetime.now()
    src, keys = cfg["source_name"], silver_dedup_keys(cfg)
    # source_type: database — bronze is a connector-managed CDC table (Lakeflow Connect
    # writes {S_BRONZE}.<src> directly). Defer until the connector's first run creates
    # it (same deferred pattern gold uses for missing silver sources).
    _db = str(cfg.get("source_type") or "files").lower() == "database"
    if _db and not spark.catalog.tableExists(f"{S_BRONZE}.{src}"):
        spark.sql(f"""INSERT INTO {S_AUDIT}.run_log
          (run_id, source_name, layer, status, rows_read, rows_written, rows_rescued,
           rows_quarantined, rows_merged, error_message, start_ts, end_ts, file_name)
          SELECT '{run_id}', '{src}', 'silver', 'success', 0, 0, 0, 0, 0,
                 'deferred - bronze CDC table {S_BRONZE}.{src} not created yet (run the Lakeflow Connect pipeline)',
                 timestamp'{start_ts}', timestamp'{datetime.datetime.now()}', NULL""")
        print(f"{src}: deferred (bronze CDC table not created yet)")
        return
    excluded = silver_excluded(cfg)
    if excluded - {c["name"] for c in cfg["columns"]}:
        raise ValueError(f"{src}: silver.exclude_columns references unknown columns {sorted(excluded - {c['name'] for c in cfg['columns']})}")
    bad_keys = (set(keys) | set(silver_merge_keys(cfg))) & excluded
    if bad_keys:
        raise ValueError(f"{src}: exclude_columns cannot contain business/merge keys {sorted(bad_keys)}")
    kept = [c for c in cfg["columns"] if c["name"] not in excluded]
    cols = ", ".join(f"`{c['name']}` {col_type(c)}" + (f" COMMENT {_q(c['comment'])}" if c.get("comment") else "")
                     for c in kept)
    t_ddl = transform_cols_ddl(cfg)
    cols = cols + (f", {t_ddl}" if t_ddl else "")
    s_cfg = cfg.get("silver") or {}
    strategy = (s_cfg.get("merge_strategy") or cfg.get("merge_strategy") or "scd1").lower()
    hist_tbl = ((s_cfg.get("scd2") or {}).get("target_table") or f"{silver_target(cfg)}_history")
    # Liquid clustering (YAML silver.cluster_by): keeps key-based join pruning sharp on silver
    # and SCD2 history as volume grows - cluster on the dedup/merge keys (the lookup path).
    cb = s_cfg.get("cluster_by") or []
    bad_cb = set(cb) - ({c["name"] for c in kept} | {t["column"] for t in silver_transformations(cfg)})
    if bad_cb:
        raise ValueError(f"{src}: silver.cluster_by references unknown columns {sorted(bad_cb)}")
    cb_cols = ", ".join(f"`{c}`" for c in cb)
    silver_ddl = f"CREATE TABLE IF NOT EXISTS {silver_target(cfg)} ({cols}, _ingest_ts TIMESTAMP, _merged_ts TIMESTAMP, _row_hash BIGINT)"
    if s_cfg.get("comment") or cfg.get("description"):
        silver_ddl += f" COMMENT {_q(s_cfg.get('comment') or cfg['description'])}"
    if s_cfg.get("table_properties"):
        sprops = ", ".join(f"{_q(k)} = {_q(v)}" for k, v in s_cfg["table_properties"].items())
        silver_ddl += f"\n      TBLPROPERTIES ({sprops})"
    spark.sql(silver_ddl)
    if cb_cols and strategy != "scd2":  # scd1 / scd1+scd2: current state is a physical table
        spark.sql(f"ALTER TABLE {silver_target(cfg)} CLUSTER BY ({cb_cols})")  # idempotent metadata op; OPTIMIZE reclusters existing data
    if strategy in ("scd2", "scd1+scd2"):
        # ensure history table + clustering BEFORE the watermark early-return below, so
        # table management runs on every pipeline run even when no new bronze rows arrived
        hcols = ", ".join(f"`{c['name']}` {col_type(c)}" + (f" COMMENT {_q(c['comment'])}" if c.get("comment") else "")
                          for c in kept)
        if t_ddl:
            hcols = hcols + f", {t_ddl}"
        hist_ddl = (f"CREATE TABLE IF NOT EXISTS {hist_tbl} (\n      {hcols}, _ingest_ts TIMESTAMP, _row_hash BIGINT,\n"
                    "      _effective_from TIMESTAMP COMMENT 'version valid from (= row _ingest_ts)',\n"
                    "      _effective_to TIMESTAMP COMMENT 'version valid to (NULL while current)',\n"
                    "      _is_current BOOLEAN COMMENT 'true = latest version of the business key')")
        if s_cfg.get("comment") or cfg.get("description"):
            hist_ddl += f" COMMENT {_q((s_cfg.get('comment') or cfg['description']) + ' - SCD2 history')}"
        if s_cfg.get("table_properties"):
            hprops = ", ".join(f"{_q(k)} = {_q(v)}" for k, v in s_cfg["table_properties"].items())
            hist_ddl += f"\n      TBLPROPERTIES ({hprops})"
        spark.sql(hist_ddl)
        if cb_cols:  # history is the volume driver - clustering its keys keeps the close-MERGE and
            # NOT EXISTS anti-join pruned to a few files instead of scanning the whole history
            spark.sql(f"ALTER TABLE {hist_tbl} CLUSTER BY ({cb_cols})")
    qcols = ", ".join(f"`{c['name']}` STRING" for c in cfg["columns"])
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {S_QUAR}.{src} (
      {qcols}, _rescued_data STRING, _source_file STRING, _ingest_ts TIMESTAMP,
      _batch_id STRING, _failed_rules ARRAY<STRING>, _quarantine_ts TIMESTAMP)""")
    # source_type: database — the bronze table is a Lakeflow Connect CDC table carrying
    # the source change timestamp (bronze.watermark_column, default _ingest_ts) instead
    # of Auto Loader file metadata. Normalize to the canonical bronze column contract
    # (_ingest_ts = change ts; _rescued_data/_source_file/_batch_id/_file_mtime = NULL)
    # and compute _row_hash with the same xxhash64 formula write_bronze uses (configured
    # columns only) — so DQ / quarantine / dedup / SCD MERGE / watermark advance stay
    # identical to the file path.
    _wm_col = str((cfg.get("bronze") or {}).get("watermark_column") or "_ingest_ts")
    _bdf = spark.table(f"{S_BRONZE}.{src}")
    if _db:
        _bdf = (_bdf.withColumn("_ingest_ts", F.col(_wm_col).cast("timestamp"))
                    .withColumn("_rescued_data", F.lit(None).cast("string"))
                    .withColumn("_source_file", F.lit(None).cast("string"))
                    .withColumn("_file_mtime", F.lit(None).cast("timestamp"))
                    .withColumn("_batch_id", F.lit(None).cast("string"))
                    .withColumn("_row_hash",
                        F.xxhash64(F.concat_ws("||", *[F.col(f"`{c['name']}`") for c in cfg["columns"]]))))
    df = (_bdf.where(F.col("_ingest_ts") > F.lit(get_watermark(src)))
          .withColumn("_failed_rules",
              F.array_compact(F.array(
                  *[F.when(~rule_expr(r), F.lit(r["name"])) for r in cfg["quality_rules"]],
                  # SYSTEM RULE (not in YAML): a bronze row that carries _rescued_data did NOT
                  # parse cleanly - it is a BAD record. PERMISSIVE still fills the leading
                  # fields, so data rules alone can pass (pipe file with trailing delimiter
                  # once merged to silver on valid-looking prefix fields). Rescued rows are
                  # quarantined here and never merged to silver - same policy for the
                  # batch (auto-delimiter) and streaming (Auto Loader) bronze paths.
                  F.when(F.col("_rescued_data").isNotNull(), F.lit("rescued_in_bronze"))))))
    # single-pass fix: cache once — every action below (quar/updates/metrics/watermark)
    # reuses this instead of re-scanning bronze + re-evaluating all rules per action.
    df = df.localCheckpoint(eager=True)  # NOT .cache(): on serverless, cache() materializes
    # to a UC temp session schema/volume, and the workspace temp-schema quota (50) has
    # blocked that before. localCheckpoint keeps the single-pass semantics (materialize
    # once, reuse for quarantine/metrics/MERGE/watermark) with executor-local storage.
    n_read = df.count()  # materializes the cache — the ONLY bronze scan of this stage
    if n_read == 0:
        pass  # localCheckpoint blocks need no explicit unpersist
        print(src, "skipped (watermark)"); return
    quar = (df.filter(F.size("_failed_rules") > 0).withColumn("_quarantine_ts", F.current_timestamp())
            .select(*[c["name"] for c in cfg["columns"]], "_rescued_data", "_source_file",
                    "_ingest_ts", "_batch_id", "_failed_rules", "_quarantine_ts"))
    n_quar = quar.count()  # single-pass fix: count BEFORE the write (on the cached df)
    quar.write.format("delta").mode("append").saveAsTable(f"{S_QUAR}.{src}")
    # Dedup ordering: _ingest_ts can tie when two versions of a key arrive in one microbatch
    # (current_timestamp() is pinned per microbatch) — _file_mtime is the deterministic tiebreak.
    w = Window.partitionBy(*[F.col(k) for k in keys]).orderBy(F.col("_ingest_ts").desc(), F.col("_file_mtime").desc())
    updates = (df.filter(F.size("_failed_rules") == 0)
               .withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")
               .withColumn("_merged_ts", F.current_timestamp()))
    # single-pass fix: materialize the dedup window ONCE — the count and all MERGEs below
    # (SCD2 close, SCD2 insert, SCD1 merge) read from this instead of re-running
    # the window + rule evaluation per action. localCheckpoint, NOT .cache(): on
    # serverless, cache() materializes to a UC temp session schema/volume, which the
    # workspace temp-schema quota (50) has blocked; localCheckpoint keeps the same
    # executor-local single-pass semantics.
    updates = updates.localCheckpoint(eager=True)
    n_merge = updates.count()
    # evaluate transformation expressions on the SILVER-TYPED projection, not the raw
    # landing strings: cast kept columns first, then compute transforms from the typed
    # values - identical semantics to backfill_transformations() (which reads silver).
    # (Previously transforms ran against raw strings here, so e.g. 'salary >= 100000'
    # implicit-cast the string to BIGINT and hard-failed on values like '95000.50'.)
    updates.select(*[F.expr(col_cast(c)) for c in kept], "_ingest_ts", "_merged_ts", "_row_hash") \
           .select(*[F.col(c["name"]) for c in kept], *transform_selects(cfg), "_ingest_ts", "_merged_ts", "_row_hash") \
           .createOrReplaceTempView(f"silver_updates_{src}")
    on = " AND ".join(f"t.`{k}` = s.`{k}`" for k in silver_merge_keys(cfg))
    # --- merge strategy (YAML): silver.merge_strategy scd1 (default) | scd2 | scd1+scd2 ---
    # (strategy + hist_tbl computed above alongside s_cfg)
    if strategy in ("scd2", "scd1+scd2"):
        # (history table + clustering ensured above, before the watermark-skip early return)
        hon = " AND ".join(f"h.`{k}` = s.`{k}`" for k in silver_merge_keys(cfg))
        # 1) close superseded versions: hash changed -> old current version ends when the new row arrived
        spark.sql(f"""MERGE INTO {hist_tbl} t USING silver_updates_{src} s ON {on}
          WHEN MATCHED AND t._is_current AND t._row_hash <> s._row_hash
          THEN UPDATE SET t._effective_to = s._ingest_ts, t._is_current = false""")
        # 2) append new versions only for changed/new keys (identical hash = no new version - same guard as SCD1)
        hcols_in = ", ".join([f"`{c['name']}`" for c in kept] + [f"`{t['column']}`" for t in silver_transformations(cfg)] + ["_ingest_ts", "_row_hash"])
        hsel = ", ".join([f"s.`{c['name']}`" for c in kept] + [f"s.`{t['column']}`" for t in silver_transformations(cfg)] + ["s._ingest_ts", "s._row_hash"])
        spark.sql(f"""INSERT INTO {hist_tbl} ({hcols_in}, _effective_from, _effective_to, _is_current)
          SELECT {hsel}, s._ingest_ts, CAST(NULL AS TIMESTAMP), true
          FROM silver_updates_{src} s
          WHERE NOT EXISTS (SELECT 1 FROM {hist_tbl} h WHERE {hon} AND h._is_current AND h._row_hash = s._row_hash)""")
    if strategy != "scd2":  # scd1 (default) and scd1+scd2 keep the physical current-state table
        spark.sql(f"""MERGE INTO {silver_target(cfg)} t USING silver_updates_{src} s ON {on}
          WHEN MATCHED AND t._row_hash <> s._row_hash THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""")
    else:  # scd2-only: current state is a VIEW over history (single source of truth, no dual-write drift)
        cur_cols = ", ".join([f"`{c['name']}`" for c in kept] + [f"`{t['column']}`" for t in silver_transformations(cfg)])
        spark.sql(f"""CREATE OR REPLACE VIEW {silver_target(cfg)} AS
          SELECT {cur_cols}, _ingest_ts, _row_hash FROM {hist_tbl} WHERE _is_current""")
    # single-pass fix: ONE aggregation computes passed/failed for ALL rules from the cached
    # df (was: two full scans + rule evaluations PER rule). Semantics preserved exactly:
    # passed = sum(rule TRUE), failed = sum(rule FALSE) — NULL evals count in neither.
    if cfg["quality_rules"]:
        agg_row = df.agg(*[x for i, r in enumerate(cfg["quality_rules"])
                           for x in (F.sum(F.when(rule_expr(r), 1).otherwise(0)).alias(f"p{i}"),
                                     F.sum(F.when(~rule_expr(r), 1).otherwise(0)).alias(f"f{i}"))]).collect()[0]
        for i, r in enumerate(cfg["quality_rules"]):
            spark.sql(f"""INSERT INTO {S_AUDIT}.dq_metrics VALUES
              ('{run_id}', '{src}', '{r['name']}', {agg_row[f"p{i}"] or 0}, {agg_row[f"f{i}"] or 0}, current_timestamp())""")
    # system rule metrics (runs even when the source has no YAML rules): rescued bronze
    # records are bad records - quarantined, never merged to silver
    agg_r = (df.agg(F.sum(F.when(F.col("_rescued_data").isNull(), 1).otherwise(0)).alias("p"),
                    F.sum(F.when(F.col("_rescued_data").isNotNull(), 1).otherwise(0)).alias("f")).collect()[0])
    spark.sql(f"""INSERT INTO {S_AUDIT}.dq_metrics VALUES
      ('{run_id}', '{src}', 'rescued_in_bronze', {agg_r["p"] or 0}, {agg_r["f"] or 0}, current_timestamp())""")
    max_ing = df.agg(F.max("_ingest_ts")).collect()[0][0]
    spark.sql(f"""MERGE INTO {S_AUDIT}.silver_watermarks t
      USING (SELECT '{src}' s, timestamp'{max_ing}' w) u ON t.source_name = u.s
      WHEN MATCHED THEN UPDATE SET last_processed_ingest_ts = greatest(t.last_processed_ingest_ts, u.w)
      WHEN NOT MATCHED THEN INSERT (source_name, last_processed_ingest_ts) VALUES (u.s, u.w)""")
    # per-file grain: attribute rows read / quarantined / merged to each bronze source file
    fcol = F.coalesce(F.col("_source_file"), F.lit("(unknown)"))
    read_quar = {r["f"]: r for r in df.groupBy(fcol.alias("f")).agg(
        F.count(F.lit(1)).alias("read"),
        F.sum(F.when(F.size("_failed_rules") > 0, 1).otherwise(0)).alias("quar")).collect()}
    merged_by_file = {r["f"]: r["m"] for r in updates.groupBy(fcol.alias("f")).agg(
        F.count(F.lit(1)).alias("m")).collect()}
    for f in sorted(set(read_quar) | set(merged_by_file)):
        rq = read_quar.get(f, {"read": 0, "quar": 0})
        m = merged_by_file.get(f, 0)
        spark.sql(f"""INSERT INTO {S_AUDIT}.run_log
          (run_id, source_name, layer, status, rows_read, rows_written, rows_rescued,
           rows_quarantined, rows_merged, error_message, start_ts, end_ts, file_name)
          VALUES ('{run_id}', '{src}', 'silver', 'success', {rq["read"]}, {m}, NULL, {rq["quar"]}, {m},
           NULL, timestamp'{start_ts}', current_timestamp(), {_q(f)})""")
    pass  # localCheckpoint blocks are released with the DataFrame - no explicit unpersist
    pass  # localCheckpoint blocks are released with the DataFrame - no explicit unpersist
    print({"source": src, "strategy": strategy, "read": n_read, "quarantined": n_quar, "merged": n_merge})

def backfill_transformations(cfg, run_id):
    """Backfill option: recompute silver.transformations for EXISTING rows from the
    source fields already stored in silver (cast types) - the incremental watermark
    and hash-guarded MERGE never revisit them after a transformation is added to the
    YAML. Idempotent: adds missing transformation columns first (schema evolution),
    then UPDATEs rows where any transformation column is still NULL (rows whose expr
    legitimately yields NULL are harmlessly re-touched). Reads silver values, NOT
    bronze - if an expr references a column absent from silver (exclude_columns) or
    a PII-masked input whose mask would surface, backfill cannot recompute it:
    re-send the source file or use runbook rebuild. _row_hash is never touched
    (transformations never join the hash), so SCD2 history and dedup stay intact.
    SCD2 history rows are backfilled with the same exprs when present."""
    src = cfg["source_name"]
    ts = silver_transformations(cfg)
    if not ts:
        print(src, "backfill skipped (no transformations declared)")
        return
    s_cfg = cfg.get("silver") or {}
    strategy = (s_cfg.get("merge_strategy") or cfg.get("merge_strategy") or "scd1").lower()
    silver_tbl = silver_target(cfg)
    hist_tbl = ((s_cfg.get("scd2") or {}).get("target_table") or f"{silver_tbl}_history")
    targets = [silver_tbl] + ([hist_tbl] if strategy in ("scd2", "scd1+scd2") else [])
    start_ts = datetime.datetime.now()
    added = []
    for t in targets:
        if not spark.catalog.tableExists(t):
            print(f"{src}: backfill skipped - {t} does not exist (no silver data yet)")
            return
        have = {str(r["col_name"]).lower() for r in spark.sql(f"DESCRIBE TABLE {t}").collect()
                if not str(r["col_name"]).startswith("#")}
        for tr in ts:
            if tr["column"].lower() not in have:
                cmt = f" COMMENT {_q(tr['comment'])}" if tr.get("comment") else ""
                spark.sql(f"ALTER TABLE {t} ADD COLUMN `{tr['column']}` {(tr.get('type') or 'STRING').upper()}{cmt}")
                added.append(f"{t}.{tr['column']}")
    set_clause = ", ".join(f"`{tr['column']}` = cast(({tr['expr']}) as {(tr.get('type') or 'STRING').upper()})"
                           for tr in ts)
    where_null = " OR ".join(f"`{tr['column']}` IS NULL" for tr in ts)
    totals = {}
    for t in targets:
        rows = spark.sql(f"UPDATE {t} SET {set_clause} WHERE {where_null}").collect()
        rd_ = rows[0].asDict() if rows else {}
        totals[t] = rd_.get("num_affected_rows", -1)
        print(f"{src}: backfill updated {totals[t]} row(s) in {t}")
    n_total = sum(v for v in totals.values() if isinstance(v, int) and v > 0)
    msg = (f"[TRANSFORM_BACKFILL] recomputed {len(ts)} transformation(s) from source fields already in silver"
           + (f"; added columns: {', '.join(added)}" if added else "")
           + f"; rows updated per table: {totals}")
    spark.sql(f"""INSERT INTO {S_AUDIT}.run_log
      (run_id, source_name, layer, status, rows_read, rows_written, rows_rescued,
       rows_quarantined, rows_merged, error_message, start_ts, end_ts, file_name)
      VALUES ('{run_id}', '{src}', 'silver', 'success', NULL, {n_total if n_total else 'NULL'}, NULL, NULL, NULL,
       {_q(msg)}, timestamp'{start_ts}', current_timestamp(), NULL)""")

for cfg in get_active_configs():
    try:
        process_silver(cfg, run_id)
        if BACKFILL_TRANSFORMS:
            backfill_transformations(cfg, run_id)
    except Exception as e:
        # containment parity with the bronze loop: one source's silver failure (bad
        # config, transient serverless temp-volume quota, ...) is recorded as a failed
        # run_log row instead of failing the whole pipeline run
        spark.sql(f"""INSERT INTO {S_AUDIT}.run_log (run_id, source_name, layer, status,
          rows_read, rows_written, rows_rescued, rows_quarantined, rows_merged, error_message, start_ts, end_ts)
          VALUES ('{run_id}', '{cfg['source_name']}', 'silver', 'failed',
          NULL, NULL, NULL, NULL, NULL, '{str(e).replace("'", "''")[:4000]}', current_timestamp(), current_timestamp())""")
        print(f"{cfg['source_name']}: silver FAILED - {str(e)[:200]}")

# COMMAND ----------

# DBTITLE 1,Stage 5 — Observability Rollup
# PII governance (mask functions, silver masks/tags incl. SCD2 history, bronze tags) moved to the
# "MDD Config Loader" notebook/job — triggered on file arrival in the config volume, since it only
# needs to run when configs or table schemas change, not on every pipeline run.
# --- Stage 4b: Gold layer (config-driven aggregate marts over silver) ---------------------
# One YAML per gold entity (top-level 'entity' key) -> one row in config.gold_configs,
# loaded + validated by the MDD Config Loader. Silver stays the single source of truth;
# gold is always derived and fully rebuildable. New gold aggregate = YAML only, zero code.
#   sources:  catalog-relative two-part silver tables + alias.col = alias.col join keys;
#             optional as_of {ts, from, to} = point-in-time join against an SCD2 history
#             table (to-col NULL/absent = still-current version).
#   grain:    the entity's primary key -> MERGE keys (+ liquid clustering on the first keys).
#   measures: {col: alias.col, agg: sum|count|avg|min|max, as, type} -> typed outputs.
#   derived:  expressions over grain/measure OUTPUT names (loader whitelist applies).
#   refresh:  'full' (P1) = exact-replace semantics — upsert on grain + DELETE target rows
#             no longer present in the sources (NOT MATCHED BY SOURCE DELETE); every run
#             is idempotent. 'incremental' (affected-groups recompute) is the planned
#             optimization phase and is rejected by the loader until then.
# The gold schema and typed target tables are created defensively (IF NOT EXISTS) so a
# greenfield deployment needs no extra setup step; source tables not created yet defer
# the entity (same catch-up pattern as the PII loader). Each entity is independently
# contained: a failure writes a failed run_log row and the remaining entities still run.

import re as _gre

def _gold_expr_refs(expr, aliases):
    """Backtick alias.col refs in a config expression so Spark parses them as the
    renamed ('alias.col') columns rather than struct field access; string literals
    are left untouched. Loader-side whitelisting keeps this evaluation safe."""
    _out = []
    for _i, _seg in enumerate(str(expr).split("'")):
        if _i % 2 == 1:
            _out.append(_seg)
        else:
            _out.append(_gre.sub(r"[A-Za-z_][A-Za-z0-9_]*\.[A-Za-z_][A-Za-z0-9_]*",
                lambda _m: (f"`{_m.group(0)}`" if _m.group(0).split(".")[0] in aliases else _m.group(0)), _seg))
    return "'".join(_out)

GOLD_AGG = {"sum", "count", "avg", "min", "max"}
_GOLD_AGG_TYPE = {"sum": "DOUBLE", "count": "BIGINT", "avg": "DOUBLE", "min": "DOUBLE", "max": "DOUBLE"}

def _gq(c):
    """Quote a gold column reference as ONE identifier. Gold sources are read with every
    column renamed to 'alias.col', so join keys and grain/measure refs never collide
    across tables; a single pair of backticks keeps dotted names from being parsed as
    struct field access."""
    return f"`{c}`"

def get_active_gold_configs():
    """Active gold entity configs from the control table, ordered by entity name.
    Returns [] when the gold control table does not exist yet (e.g. greenfield before
    the first Config Loader run) — Stage 4b is then a no-op, bronze/silver unchanged."""
    if not spark.catalog.tableExists(f"{S_CONFIG}.gold_configs"):
        return []
    return [json.loads(r["config"]) for r in
            spark.sql(f"SELECT config FROM {S_CONFIG}.gold_configs WHERE active ORDER BY entity").collect()]

def _gold_src_df(src):
    """Read one gold source spec: catalog-relative two-part table (silver.sales ->
    <catalog>.silver.sales — greenfield catalogs stay out of the YAML), every column
    renamed to 'alias.col' so identical column names across sources stay unambiguous."""
    parts = str(src["table"]).split(".")
    al = str(src.get("alias") or parts[1])
    df = spark.table(f"{CAT}.{parts[0]}.{parts[1]}")
    df = df.toDF(*[f"{al}.{c}" for c in df.columns])
    drops = [f"{al}.{str(ex).split('.')[-1]}" for ex in (src.get("exclude") or [])
             if "." not in str(ex) or str(ex).split(".")[0] == al]
    return al, (df.drop(*drops) if drops else df)

def process_gold(cfg, run_id):
    """Build one gold entity: typed source join -> grain aggregation -> typed projection
    (cast-first, then derived — same discipline as the silver merge path) -> exact-replace
    MERGE on the grain (UPDATE / INSERT / NOT MATCHED BY SOURCE DELETE)."""
    t0 = datetime.datetime.now()
    ent = cfg["entity"]
    srcs = cfg.get("sources") or []
    grain_specs = cfg.get("grain") or []
    meas = cfg.get("measures") or []
    ders = cfg.get("derived") or []
    grain_keys = [str(gc.get("as") or str(gc["col"]).split(".")[-1]) for gc in grain_specs]
    # deferred (not an error): a source table has not been created yet — normal in a
    # fresh environment before the first bronze/silver run; the entity builds once its
    # inputs exist (the PII loader defers missing masks the same way).
    for s in srcs:
        parts = str(s["table"]).split(".")
        if not spark.catalog.tableExists(f"{CAT}.{parts[0]}.{parts[1]}"):
            spark.sql(f"""INSERT INTO {S_AUDIT}.run_log
              (run_id, source_name, layer, status, rows_read, rows_written, rows_rescued,
               rows_quarantined, rows_merged, error_message, start_ts, end_ts, file_name)
              SELECT '{run_id}', '{ent}', 'gold', 'success', 0, 0, 0, 0, 0,
                     'deferred - source table {CAT}.{parts[0]}.{parts[1]} not created yet',
                     timestamp'{t0}', timestamp'{datetime.datetime.now()}', NULL""")
            print(f"gold {ent}: deferred (source table {parts[1]} not created yet)")
            return
    # base source + left joins (plain key equalities, optionally wrapped in an SCD2
    # point-in-time/as-of range when as_of {ts, from, to} is configured)
    _srcdfs, _aliases = {}, set()
    for s in srcs:
        _al, _sdf = _gold_src_df(s)
        _srcdfs[_al] = _sdf
        _aliases.add(_al)
    # pre-aggregation transformations: typed cast-first expressions on ONE source alias,
    # addressed downstream as alias.<as> (grain/measures may reference them)
    for t in cfg.get("transformations") or []:
        _srcdfs[str(t["source"])] = _srcdfs[str(t["source"])].withColumn(
            f"{t['source']}.{t['as']}",
            F.expr(f"cast(({_gold_expr_refs(t['expr'], _aliases)}) as {t['type']})"))
    df = _srcdfs[str(srcs[0].get("alias") or str(srcs[0]["table"]).split(".")[1])]
    for s in srcs[1:]:
        rdf = _srcdfs[str(s.get("alias") or str(s["table"]).split(".")[1])]
        cond = None
        ao = s.get("as_of")
        if ao:
            cond = (F.expr(f"{_gq(ao['from'])} <= {_gq(ao['ts'])}") &
                    (F.expr(f"{_gq(ao['to'])} IS NULL") | F.expr(f"{_gq(ao['ts'])} < {_gq(ao['to'])}")))
        for c in s.get("join") or []:
            l, r = [p.strip() for p in str(c).split("=")]
            eq = F.expr(f"{_gq(l)} = {_gq(r)}")
            cond = eq if cond is None else (cond & eq)
        df = df.join(rdf, cond, "left")
    # refresh: incremental — recompute ONLY the grain keys touched since the last
    # watermark (any source row with _merged_ts > watermark). Sources without a
    # _merged_ts column fall back to a full recompute for that run. The hourly
    # orchestration cron makes this an hourly incremental job; refresh: full keeps
    # the exact-replace mode (SCD2 merge itself is unchanged — only the updates set
    # shrinks to the affected keys).
    _refresh = str(cfg.get("refresh") or "full").lower()
    _wm_tbl = f"{S_AUDIT}.gold_watermarks"
    _inc_note, _inc_ok = "", False
    if _refresh == "incremental":
        _als = [str(s.get("alias") or str(s["table"]).split(".")[1]) for s in srcs]
        try:
            spark.sql(f"CREATE TABLE IF NOT EXISTS {_wm_tbl} (entity STRING, watermark_ts TIMESTAMP, updated_ts TIMESTAMP) USING DELTA")
        except Exception as _we:
            print(f"gold {ent}: watermark table skipped - {str(_we)[:160]}")
        _wm = None
        if spark.catalog.tableExists(_wm_tbl):
            _wr = spark.sql(f"SELECT watermark_ts FROM {_wm_tbl} WHERE entity = '{ent}'").collect()
            _wm = _wr[0][0] if _wr else None
        if not all(f"{_a}._merged_ts" in df.columns for _a in _als):
            _inc_note = "incremental skipped this run - a source lacks _merged_ts (full recompute)"
            print(f"gold {ent}: {_inc_note}")
        else:
            _inc_ok = True
            df.createOrReplaceTempView(f"gold_joined_{ent}")
            _kcols = ", ".join(f"{_gq(gc['col'])} AS k{i}" for i, gc in enumerate(grain_specs))
            _jcond = " AND ".join(f"j.{_gq(gc['col'])} <=> a.k{i}" for i, gc in enumerate(grain_specs))
            if _wm is None:
                _aff_sql = f"SELECT DISTINCT {_kcols} FROM gold_joined_{ent}"
                _inc_note = "incremental cold start - full grain computed, watermark initialized"
            else:
                _chg = " OR ".join(f"{_gq(f'{_a}._merged_ts')} > timestamp'{_wm}'" for _a in _als)
                _aff_sql = f"SELECT DISTINCT {_kcols} FROM gold_joined_{ent} WHERE {_chg}"
                _inc_note = f"incremental - grain keys with source _merged_ts > timestamp'{_wm}'"
            df = spark.sql(f"SELECT j.* FROM gold_joined_{ent} j JOIN ({_aff_sql}) a ON {_jcond}")
    # schema-change guard: gold is derived and rebuildable — when the configured outputs
    # (names AND order) no longer match the existing target, rebuild it from scratch
    # rather than MERGE-failing on the old shape. The optional snapshot-history table
    # follows the same rule (its snapshot rows are per-run copies, never unique data).
    # Runs BEFORE aggregation so an incremental run that drops the target resets to the
    # full joined view — the affected-keys filter above would otherwise under-fill the
    # rebuilt (empty) table (cold-start semantics: full grain, watermark re-initialized).
    tgt = f"{S_GOLD}.{ent}"
    _want = ([str(gc.get('as') or str(gc['col']).split('.')[-1]) for gc in grain_specs] +
             [str(m['as']) for m in meas] + [str(d['as']) for d in ders])
    _hist = str(cfg.get("history") or "none").lower()
    if _hist == "scd2":
        _want = _want + ["_valid_from", "_valid_to", "_is_current"]
    _schema_rebuilt = False
    if spark.catalog.tableExists(tgt):
        _have = spark.sql(f"SELECT * FROM {tgt} LIMIT 0").columns
        if _have != _want:
            spark.sql(f"DROP TABLE {tgt}")
            _schema_rebuilt = True
            print(f"gold {ent}: output schema changed - target rebuilt (gold is derived/rebuildable)")
    if _hist == "snapshot" and spark.catalog.tableExists(f"{tgt}__history"):
        _hhave = spark.sql(f"SELECT * FROM {tgt}__history LIMIT 0").columns
        if _hhave != _want + ["_snapshot_ts", "_run_id"]:
            spark.sql(f"DROP TABLE {tgt}__history")
            print(f"gold {ent}: history schema changed - history table rebuilt")
    if _schema_rebuilt and _inc_ok:
        df = spark.sql(f"SELECT * FROM gold_joined_{ent}")
        _inc_note = "target schema changed - full recompute (cold-start semantics)"
        print(f"gold {ent}: schema rebuild on an incremental entity - full grain recomputed")
    # aggregate: grain + one untyped output per measure (typing happens in the projection)
    if meas:
        agg = df.groupBy(*[F.expr(_gq(gc["col"])) for gc in grain_specs]).agg(*[
            F.expr(f"{str(m['agg']).lower()}({_gq(m['col'])})").alias(str(m["as"])) for m in meas])
    else:
        agg = df.select(*[F.expr(_gq(gc["col"])) for gc in grain_specs]).distinct()
    # typed projection: grain + measures first, derived on the typed outputs
    proj = [F.expr(f"cast({_gq(gc['col'])} as {str(gc.get('type') or 'STRING')})")
                 .alias(str(gc.get("as") or str(gc["col"]).split(".")[-1])) for gc in grain_specs]
    proj += [F.expr(f"cast({_gq(m['as'])} as {str(m.get('type') or _GOLD_AGG_TYPE[str(m['agg']).lower()])})")
                  .alias(str(m["as"])) for m in meas]
    proj += [F.expr(f"cast(({str(d['expr'])}) as {str(d.get('type') or 'DOUBLE')})")
                  .alias(str(d["as"])) for d in ders]
    updates = agg.select(*proj)
    n_read = updates.count()
    # (schema-change guard moved above, before aggregation — see _schema_rebuilt)
    # greenfield-safe bootstrap: schema + typed table (runs as the bundle SP in production)
    try:
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {S_GOLD} COMMENT 'Gold layer - config-driven aggregate marts over silver (framework Stage 4b)'")
    except Exception:
        if not spark.catalog.tableExists(tgt):
            raise
    # read-only access for interactive consumers / AI agents running as account users
    # (user-approved grant decision 2026-12-28; schema-level covers future tables + the
    # generated <entity>_metrics semantic models; best-effort, never blocks the run)
    try:
        spark.sql(f"GRANT USE SCHEMA ON SCHEMA {S_GOLD} TO `account users`")
        spark.sql(f"GRANT SELECT ON SCHEMA {S_GOLD} TO `account users`")
    except Exception as _ge:
        print(f"gold {ent}: grant skipped - {str(_ge)[:160]}")
    # typed target DDL + layout, hoisted so the optional snapshot-history table reuses it
    ddl = ",\n      ".join(
        [f"{str(gc.get('as') or str(gc['col']).split('.')[-1])} {str(gc.get('type') or 'STRING')}" for gc in grain_specs] +
        [f"{str(m['as'])} {str(m.get('type') or _GOLD_AGG_TYPE[str(m['agg']).lower()])}" for m in meas] +
        [f"{str(d['as'])} {str(d.get('type') or 'DOUBLE')}" for d in ders])
    _topts = cfg.get("table_options") or {}
    _cb = _topts.get("cluster_by") or grain_keys[:2]
    cluster = (f"\n      CLUSTER BY ({', '.join(_gq(k) for k in _cb)})"
               if _cb else "")
    _props = _topts.get("properties") or {}
    tblprops = ("\n      TBLPROPERTIES (" +
                ", ".join(f"'{k}' = '{v}'" for k, v in _props.items()) + ")") if _props else ""
    _hist_cols = (",\n      _valid_from TIMESTAMP,\n      _valid_to TIMESTAMP,\n      _is_current BOOLEAN"
                  if _hist == "scd2" else "")
    if not spark.catalog.tableExists(tgt):
        spark.sql(f"CREATE TABLE IF NOT EXISTS {tgt} (\n      {ddl}{_hist_cols}\n){cluster}{tblprops}")
    updates.createOrReplaceTempView(f"gold_updates_{ent}")
    _on = " AND ".join(f"t.{_gq(k)} <=> s.{_gq(k)}" for k in grain_keys)
    if _hist == "scd2":
        # SCD Type 2: only CURRENT rows match. A grain row whose measure/derived values
        # changed is closed (_valid_to = run ts, _is_current = false) and its new version
        # is inserted as the current one; unchanged rows and closed history are untouched
        # and there is no BY-SOURCE delete (history is never destroyed). New grain rows
        # start at version 1 (_valid_from = run ts, _valid_to NULL, _is_current true).
        _scd_ts = datetime.datetime.now()
        _mcols = [str(m['as']) for m in meas] + [str(d['as']) for d in ders]
        # ANY measure/derived change (OR, not AND) must produce a new SCD2 version —
        # AND-semantics silently ignored changes that did not move every measure at once
        _chg = " OR ".join(f"NOT (t.{_gq(c)} <=> s.{_gq(c)})" for c in _mcols) or "FALSE"
        _ins_cols = ", ".join(f"s.{_gq(c)}" for c in _want[:len(_want) - 3])
        _tgt_cols = ", ".join(_gq(c) for c in _want[:len(_want) - 3])
        m_row = spark.sql(f"""MERGE INTO {tgt} t USING gold_updates_{ent} s
            ON {_on} AND t._is_current
            WHEN MATCHED AND ({_chg}) THEN UPDATE SET t._valid_to = timestamp'{_scd_ts}', t._is_current = false
            WHEN NOT MATCHED THEN INSERT ({_tgt_cols}, _valid_from, _valid_to, _is_current)
            VALUES ({_ins_cols}, timestamp'{_scd_ts}', NULL, true)""").collect()[0]
        _newv = spark.sql(f"""INSERT INTO {tgt}
            SELECT {_ins_cols}, timestamp'{_scd_ts}', NULL, true FROM gold_updates_{ent} s
            WHERE EXISTS (SELECT 1 FROM {tgt} t WHERE {_on} AND t._is_current = false AND t._valid_to = timestamp'{_scd_ts}')""").collect()
        n_closed = int(m_row["num_affected_rows"])
        n_newver = int(_newv[0]["num_affected_rows"]) if _newv else 0
        n_written = n_closed + n_newver
        print(f"gold {ent}: SCD2 - {n_closed} row(s) merged (closed/inserted v1), {n_newver} new version(s)")
    else:
        # SCD1 / none / snapshot: NULL-safe (<=>) grain keys: NULL-key rows (e.g. a missed
        # dimension join) MERGE instead of re-INSERTing as duplicates on every run.
        # exact-replace delete is a FULL-mode semantic: with incremental updates
        # (only affected keys) BY-SOURCE would delete every untouched grain row
        _del = "" if _inc_ok else "\n            WHEN NOT MATCHED BY SOURCE THEN DELETE"
        m_row = spark.sql(f"""MERGE INTO {tgt} t USING gold_updates_{ent} s
            ON {_on}
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *{_del}""").collect()[0]
        n_written = int(m_row["num_affected_rows"])
    # optional snapshot history (history: snapshot): append-only per-run copy of the
    # entity state in <entity>__history for point-in-time analysis of the mart itself
    if _hist == "snapshot":
        htgt = f"{tgt}__history"
        if not spark.catalog.tableExists(htgt):
            spark.sql(f"CREATE TABLE IF NOT EXISTS {htgt} (\n      {ddl},\n      _snapshot_ts TIMESTAMP, _run_id STRING\n){cluster}{tblprops}")
        updates.select("*", F.lit(datetime.datetime.now()).cast("timestamp").alias("_snapshot_ts"),
                       F.lit(run_id).alias("_run_id")).write.mode("append").saveAsTable(htgt)
        print(f"gold {ent}: history snapshot appended to {ent}__history")
    # advance the incremental watermark ONLY after a successful MERGE — a failed run
    # leaves it in place so the next run reprocesses the same window (at-least-once)
    if _inc_ok:
        _als = [str(s.get("alias") or str(s["table"]).split(".")[1]) for s in srcs]
        _nwm = spark.sql(f"""SELECT greatest({", ".join(f"max({_gq(f'{_a}._merged_ts')})" for _a in _als)}) AS wm
                             FROM gold_joined_{ent}""").collect()[0]["wm"]
        if _nwm is not None:
            spark.sql(f"DELETE FROM {_wm_tbl} WHERE entity = '{ent}'")
            spark.sql(f"INSERT INTO {_wm_tbl} VALUES ('{ent}', timestamp'{_nwm}', current_timestamp())")
            _inc_note += f"; watermark -> timestamp'{_nwm}'"
            print(f"gold {ent}: watermark advanced to {_nwm}")
    # AI-readiness metadata: table/column comments + tags, NOT NULL grain, informational
    # PRIMARY KEY. Best-effort per statement (metadata never fails the build).
    _cols_meta = cfg.get("columns") or {}
    _outs_data = _want[:len(_want) - 3] if _hist == "scd2" else list(_want)
    _stmts = []
    if str(cfg.get("description") or "").strip():
        _stmts.append(f"COMMENT ON TABLE {tgt} IS '" + str(cfg['description']).strip().replace("'", "''") + "'")
    for _tk, _tv in (cfg.get("tags") or {}).items():
        _stmts.append(f"ALTER TABLE {tgt} SET TAGS ('{_tk}'='{_tv}')")
    for _cn in _outs_data:
        _cm = _cols_meta.get(_cn) or {}
        _cd = str(_cm.get("description") or "").strip().replace("'", "''")
        if _cd:
            _stmts.append(f"ALTER TABLE {tgt} ALTER COLUMN {_gq(_cn)} COMMENT '" + _cd + "'")
        for _tk, _tv in (_cm.get("tags") or {}).items():
            _stmts.append(f"ALTER TABLE {tgt} ALTER COLUMN {_gq(_cn)} SET TAGS ('{_tk}'='{_tv}')")
    for _gn in grain_keys:
        _stmts.append(f"ALTER TABLE {tgt} ALTER COLUMN {_gq(_gn)} SET NOT NULL")
    _pk = [str(p) for p in (cfg.get("primary_key") or [])] or grain_keys
    _stmts.append(f"ALTER TABLE {tgt} DROP CONSTRAINT IF EXISTS pk_{ent}")
    _stmts.append(f"ALTER TABLE {tgt} ADD CONSTRAINT pk_{ent} PRIMARY KEY({', '.join(_gq(p) for p in _pk)})")
    for _st in _stmts:
        try:
            spark.sql(_st)
        except Exception as _me:
            print(f"gold {ent}: metadata skipped - {str(_me)[:160]}")
    # Semantic model (Agentic AI / Genie / BI-ready Unity Catalog metric view), GENERATED
    # from the same config so definitions can never drift from the table: grain outputs
    # become dimensions (comment from columns.<name>.description), measures keep their
    # config aggregation, derived ratios recompose MEASURE()s, currency_usd-tagged
    # measures get USD formatting, and SCD2 sources read current rows only. First run
    # CREATEs; later runs ALTER (preserving grants on the view).
    try:
        import yaml as _yml
        _sm_name = f"{S_GOLD}.{ent}_metrics"
        _src = ("SELECT " + ", ".join(_gq(c) for c in _outs_data) + " FROM " + tgt +
                (" WHERE _is_current" if _hist == "scd2" else ""))
        _mset = {str(m["as"]) for m in meas}
        _sm = {"version": 1.1, "source": _src,
               "comment": str(cfg.get("description") or f"Semantic model for gold entity {ent} (generated by the MDD framework from the gold config)."),
               "dimensions": [], "measures": []}
        for _nm in [str(gc.get('as') or str(gc['col']).split('.')[-1]) for gc in grain_specs]:
            _dc = (_cols_meta.get(_nm) or {}).get("description")
            _sm["dimensions"].append({"name": _nm, "expr": _nm, **({"comment": str(_dc)} if _dc else {})})
        for m in meas:
            _nm = str(m["as"]); _cm = _cols_meta.get(_nm) or {}
            # the semantic model reads the PRE-AGGREGATED mart: re-aggregating a stored
            # count must SUM the counts (COUNT would count mart rows, not business
            # events); sum/min/max stay, avg keeps unweighted-average semantics
            _smagg = "SUM" if str(m["agg"]).lower() == "count" else str(m["agg"]).upper()
            _e = {"name": _nm, "expr": f"{_smagg}({_nm})"}
            if _cm.get("description"):
                _e["comment"] = str(_cm["description"])
            if (_cm.get("tags") or {}).get("measure") == "currency_usd":
                _e["format"] = {"type": "currency", "currency_code": "USD"}
            _sm["measures"].append(_e)
        for d in ders:
            _nm = str(d["as"]); _cm = _cols_meta.get(_nm) or {}
            _rm = _gre.fullmatch(r"\s*([A-Za-z_]\w*)\s*/\s*([A-Za-z_]\w*)\s*", str(d["expr"]))
            if _rm and _rm.group(1) in _mset and _rm.group(2) in _mset:
                _expr = f"MEASURE({_rm.group(1)}) / MEASURE({_rm.group(2)})"
            else:
                _expr = f"AVG({_nm})"
            _e = {"name": _nm, "expr": _expr}
            if _cm.get("description"):
                _e["comment"] = str(_cm["description"])
            if (_cm.get("tags") or {}).get("measure") == "currency_usd":
                _e["format"] = {"type": "currency", "currency_code": "USD"}
            _sm["measures"].append(_e)
        _sm_yaml = _yml.safe_dump(_sm, sort_keys=False, default_flow_style=False, allow_unicode=True)
        _sm_exists = spark.catalog.tableExists(_sm_name)
        _sm_ddl = (f"ALTER VIEW {_sm_name} AS $$\n{_sm_yaml}$$" if _sm_exists else
                   f"CREATE VIEW {_sm_name}\nWITH METRICS\nLANGUAGE YAML\nAS $$\n{_sm_yaml}$$")
        spark.sql(_sm_ddl)
        _sm_status, _sm_err = ("updated" if _sm_exists else "created"), ""
        print(f"gold {ent}: semantic model {_sm_status} -> {_sm_name}")
    except Exception as _se:
        _sm_status, _sm_err = "skipped", str(_se)[:400]
        print(f"gold {ent}: semantic model skipped - {str(_se)[:160]}")
    # semantic-model health registry: written SP-side every gold run so ops and users
    # can confirm the semantic layer without any gold privileges (audit is user-readable)
    try:
        spark.sql(f"CREATE TABLE IF NOT EXISTS {S_AUDIT}.sm_registry "
                  "(entity STRING, sm_name STRING, status STRING, error STRING, updated_ts TIMESTAMP) USING DELTA")
        spark.sql(f"DELETE FROM {S_AUDIT}.sm_registry WHERE entity = '{ent}'")
        _safe_err = _sm_err.replace("'", "''")
        spark.sql(f"INSERT INTO {S_AUDIT}.sm_registry VALUES "
                  f"('{ent}', '{S_GOLD}.{ent}_metrics', '{_sm_status}', '{_safe_err}', current_timestamp())")
        print(f"gold {ent}: sm_registry <- {_sm_status}")
    except Exception as _rge:
        print(f"gold {ent}: sm_registry write failed - {str(_rge)[:160]}")
    spark.sql(f"""INSERT INTO {S_AUDIT}.run_log
      (run_id, source_name, layer, status, rows_read, rows_written, rows_rescued,
       rows_quarantined, rows_merged, error_message, start_ts, end_ts, file_name)
      SELECT '{run_id}', '{ent}', 'gold', 'success', {n_read}, {n_written}, 0, 0, 0,
             {("'" + _inc_note.replace("'", "''") + "'") if _inc_note else "NULL"},
             timestamp'{t0}', timestamp'{datetime.datetime.now()}', NULL""")
    print(f"gold {ent}: {n_written} affected row(s) at grain ({', '.join(grain_keys)})" + (f" [{_inc_note}]" if _inc_note else ""))

# Gold build loop — runs after the silver loop (Stage 3), independently contained per entity.
_gold_ok, _gold_fail = 0, 0
for _gcfg in get_active_gold_configs():
    try:
        process_gold(_gcfg, run_id)
        _gold_ok += 1
    except Exception as e:
        _gold_fail += 1
        _emsg = str(e).replace("'", "''")[:2000]
        spark.sql(f"""INSERT INTO {S_AUDIT}.run_log
          (run_id, source_name, layer, status, rows_read, rows_written, rows_rescued,
           rows_quarantined, rows_merged, error_message, start_ts, end_ts, file_name)
          SELECT '{run_id}', '{_gcfg.get("entity")}', 'gold', 'failed', 0, 0, 0, 0, 0,
                 '{_emsg}', timestamp'{datetime.datetime.now()}', timestamp'{datetime.datetime.now()}', NULL""")
        print(f"gold {_gcfg.get('entity')}: FAILED - {str(e)[:200]}")
if _gold_ok or _gold_fail:
    print(f"gold done: {_gold_ok} ok, {_gold_fail} failed")# COMMAND ----------

spark.sql(f"""
WITH b AS (SELECT source_name, sum(rows_read) bronze_rows, sum(rows_rescued) rescued
           FROM {S_AUDIT}.run_log WHERE layer='bronze' GROUP BY 1),
     s AS (SELECT source_name, sum(rows_quarantined) quarantined, sum(rows_merged) silver_rows
           FROM {S_AUDIT}.run_log WHERE layer='silver' GROUP BY 1)
SELECT b.source_name, b.bronze_rows, b.rescued, s.quarantined, s.silver_rows
FROM b LEFT JOIN s ON b.source_name=s.source_name ORDER BY 1""").display()

spark.sql(f"""SELECT source_name, rule_name, sum(failed_rows) failed
  FROM {S_AUDIT}.dq_metrics WHERE failed_rows > 0 GROUP BY 1,2 ORDER BY 1,2""").display()

# COMMAND ----------

# DBTITLE 1,Operations Runbook
# MAGIC %md
# MAGIC ## Operations
# MAGIC * **Add a new source:** drop `*.yaml` into the config volume + a source folder in the landing volume, then run the Config Loader job (new sources start active) — the next pipeline run picks them up. No code changes.
# MAGIC * **Incremental processing:** Auto Loader checkpoints (bronze) and `audit.silver_watermarks` (silver) make every run incremental and idempotent — safe to re-run.
# MAGIC * **Data quality:** rules live in each YAML; failing rows land in `mdd_platform.quarantine.<source>` with `_failed_rules`; metrics in `audit.dq_metrics`.
# MAGIC * **Rescue:** schema-drifted columns land in bronze `_rescued_data` (JSON with column names + file path) — never lost, review and fold into the YAML schema when a drift is legitimate.
# MAGIC * **PII:** declared in `pii_columns` in YAML → column tags + masking functions applied at silver. Governed tag policy on the `pii` key restricts values to email/phone/etc.
# MAGIC * **Schedule:** this notebook runs as the hourly task of the "MDD Pipeline Orchestration Job" — everything is `availableNow`/watermark-based so runs drain only new data.
# MAGIC * **Config reloads preserve `active`:** the Config Loader's `load_configs()` refreshes config content but never flips the `active` flag on reload — deactivate a source via the control table (`UPDATE mdd_platform.config.pipeline_configs SET active=false WHERE source_name=...`), not by removing its YAML. Genuinely new YAMLs still start active on first load.
# MAGIC * **Dedup tiebreak:** silver dedup orders by `_ingest_ts`, then `_file_mtime`. `current_timestamp()` is pinned per microbatch, so two versions of the same business key arriving in one Auto Loader microbatch tie on `_ingest_ts`; the newer file wins deterministically via `_file_mtime` (captured from `_metadata.file_modification_time` at bronze ingestion).
# MAGIC * **File-level audit:** `audit.run_log` is per-file grain — one row per (run, source, layer, file), with `file_name` = the bronze `_source_file`. A run covering N files writes N rows; roll up with SUM/GROUP BY. Failed runs log a single row with NULL `file_name`.
# MAGIC * **Auto delimiter:** set `options.delimiter: 'auto'` in the source YAML (or fixed, e.g. `'|'`). Auto sniffs each NEW file's header line (`, ; | tab`) and parses with that delimiter - comma- and pipe-delimited CSVs can mix in one source folder. Previously ingested files are skipped via bronze `_source_file` provenance, so switching an existing source to `auto` never reprocesses old files. Token-count-mismatched rows land fully in `_rescued_data` (batch PERMISSIVE semantics - stricter than the streaming rescue, which keeps partially parsed fields). Vendor trailing delimiters (every line ending with the delimiter, e.g. pipe exports) are detected per file and absorbed via a temporary `_trailing_pad` field, so such files parse clean without rescue flags.
# MAGIC * **Excel sources (xlsx/xls):** `format: xlsx` in the source YAML routes to the native built-in Excel reader (DBR 17.1+; distributed, no external libraries, verified on serverless). Options: `sheet_name` (default first sheet), `data_address` (cell range, e.g. `Sheet1!A3:E50`; wins over sheet_name), `header_rows` (default 1). Excel headers must match the YAML column names: extra columns are ignored, missing ones become NULL (silver DQ catches them). Datetime cells are stringified with each column's YAML date format (identical to the CSV feed); declare `decimal(p,s)` for numeric columns so amounts stringify exactly. Excel has no corrupt-record rescue: malformed cells null out (`try_cast`) and silver DQ is the net.
# MAGIC * **Mixed-format folders (JSON / XML / Parquet alongside CSV/Excel):** file dispatch is per file by extension, so ONE source folder may mix `.csv`, `.xlsx/.xls`, `.json/.jsonl/.ndjson`, `.xml`, `.parquet` files with the same columns. JSON: flat objects, keys = column names (extra keys ignored, missing NULL); `options.multiline: 'true'` for pretty-printed files; malformed records rescue into quarantine exactly like CSV. XML: flat child elements, requires `options.row_tag` (the repeating element, e.g. `row_tag: claim` for `<claims><claim>…</claim></claims>`). Parquet: typed columns stringify identically to Excel (declare `decimal(p,s)` and date formats in the YAML); single-file drops only. Unknown extensions fail loudly per file with a run_log error. The same record delivered in two formats dedups in silver (`_row_hash` + business-key MERGE).
# MAGIC * **Rescued = bad record policy:** any bronze row carrying `_rescued_data` fails the SYSTEM rule `rescued_in_bronze` (visible in `audit.dq_metrics` and in quarantine `_failed_rules`) and is routed to quarantine — it is NEVER merged to silver, even when the parsed prefix fields look valid. Applies to both the auto-delimiter batch path and the Auto Loader streaming path.

# COMMAND ----------


