# Databricks notebook source
# DBTITLE 1,MDD Config Loader
# MAGIC %md
# MAGIC # MDD Config Loader
# MAGIC
# MAGIC **Trigger:** file arrival in `/Volumes/mdd_platform/config/config_files/` (job-level file-arrival trigger, 60s debounce; also runs via Run Now) — NOT on every pipeline run.
# MAGIC > Note: the file-arrival trigger is **UNPAUSED** (enabled 2026-11-08) — new/changed YAML configs dropped into the volume auto-load within ~2 min. Explicit runs (Run Now, and the schema-evolution runbook's synchronous call) also always work.
# MAGIC
# MAGIC Responsibilities:
# MAGIC 1. **Load/refresh YAML configs** into `mdd_platform.config.pipeline_configs` (idempotent MERGE; reloads never flip the `active` flag).
# MAGIC 2. **PII governance** — create mask functions, apply tags+masks on silver targets (incl. SCD2 history) **and quarantine tables**, tags on bronze raw columns. Deferred PII (targets not yet created) is caught up on the next loader run.
# MAGIC 3. **Validate transformation definitions** in YAML before they reach the pipeline.
# MAGIC 4. **Gold entity configs** — YAMLs with a top-level `entity` key (conventional home: `config_files/gold/`, root also scanned) load into `mdd_platform.config.gold_configs` and apply PII tags/masks to gold outputs (validated: catalog-relative source tables, join keys, optional per-source `exclude`, pre-aggregation `transformations`, grain, whitelisted aggregates and derived expressions, `pii_columns`, `table_options` cluster_by + Delta properties, `history` mode).

# COMMAND ----------

# DBTITLE 1,Load configs + apply PII governance
import yaml, json, datetime
from pyspark.sql import functions as F

# Catalog: bundle variable — the loader job passes catalog_name as a task parameter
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
CFG_VOL = f"/Volumes/{CAT}/{SCHEMAS['config']}/config_files"

def _local(p): return p.replace("dbfs:", "").replace("file:", "")
def _q(s): return "'" + str(s).replace("'", "''") + "'"

def ensure_framework_tables():
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {S_CONFIG}.pipeline_configs (
      source_name STRING, config STRING, business_keys STRING, pii_columns STRING,
      quality_rules STRING, file_path STRING, active BOOLEAN, last_loaded_ts TIMESTAMP)""")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {S_CONFIG}.gold_configs (
      entity STRING, config STRING, sources STRING, grain STRING,
      file_path STRING, active BOOLEAN, last_loaded_ts TIMESTAMP)""")

import re as _re
# --- Lightweight safety gate for silver.transformations ---------------------------------
# Expressions may only use these functions, plain column references, arithmetic and literals
# (row-deterministic; no subqueries, no DDL, no string interpolation tricks). Fail the loader
# loudly on anything else - configs stay metadata, never arbitrary SQL execution.
TFN_ALLOW = {"cast", "concat", "trim", "ltrim", "rtrim", "upper", "lower", "initcap", "length",
             "substring", "substr", "split", "replace", "regexp_replace", "regexp_extract",
             "regexp_extract_all", "round", "bround", "ceil", "floor", "abs", "coalesce",
             "lpad", "rpad", "reverse", "if", "nullif", "nanvl", "power", "mod", "sqrt", "exp", "ln", "log"}
TFN_KEYWORDS = {"as", "case", "when", "then", "else", "end", "and", "or", "not", "in", "like",
                "between", "is", "null", "true", "false", "interval", "div", "decimal", "int",
                "integer", "bigint", "smallint", "tinyint", "double", "float", "string", "varchar",
                "char", "timestamp", "date", "boolean", "numeric"}

def validate_transformations(cfg):
    """Validates the silver section: transformations (expr whitelist) + exclude_columns."""
    src = cfg.get("source_name")
    s_sec = cfg.get("silver") or {}
    t_list = s_sec.get("transformations") or []
    known = {c["name"] for c in cfg["columns"]}
    excluded = set(s_sec.get("exclude_columns") or [])
    if excluded:
        if excluded - known:
            raise ValueError(f"{src}: silver.exclude_columns references unknown columns {sorted(excluded - known)}")
        key_cols = (set(cfg.get("business_keys") or []) | set(s_sec.get("business_keys") or [])
                    | set(s_sec.get("merge_keys") or []))
        if excluded & key_cols:
            raise ValueError(f"{src}: exclude_columns cannot contain business/merge keys {sorted(excluded & key_cols)}")
        if excluded & {t.get("column") for t in t_list}:
            raise ValueError(f"{src}: exclude_columns cannot contain transformation targets {sorted(excluded & {t.get('column') for t in t_list})}")
        print(f"{src}: {len(excluded)} column(s) excluded from silver (kept in bronze/quarantine/_row_hash)")
    if not t_list:
        return
    seen = set()
    for t in t_list:
        col, typ, expr = t.get("column"), str(t.get("type") or "string"), str(t.get("expr") or "")
        if not col or not _re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", col):
            raise ValueError(f"{src}: bad transformation column name {col!r}")
        if not _re.fullmatch(r"[A-Za-z0-9_(), ]+", typ):
            raise ValueError(f"{src}: transformation {col}: suspicious type {typ!r}")
        if col in known or col in seen:
            raise ValueError(f"{src}: transformation target {col} collides with an existing column")
        seen.add(col)
        if ";" in expr or "--" in expr or "`" in expr or _re.search(r"\bselect\b", expr, _re.I):
            raise ValueError(f"{src}: transformation {col}: forbidden tokens in expr")
        fns = {m.lower() for m in _re.findall(r"([A-Za-z_][A-Za-z0-9_]*)\s*\(", expr)}
        bad = fns - TFN_ALLOW - TFN_KEYWORDS  # type specs like decimal(8,2) aren't function calls
        if bad:
            raise ValueError(f"{src}: transformation {col}: functions not allowed {sorted(bad)}")
        bare = _re.sub(r"'[^']*'", "''", expr)  # ignore string literals before identifier scan
        idents = set(_re.findall(r"[A-Za-z_][A-Za-z0-9_]*", bare))
        unknown = {i for i in idents if i not in known and i.lower() not in TFN_ALLOW
                   and i.lower() not in TFN_KEYWORDS}
        if unknown:
            raise ValueError(f"{src}: transformation {col}: unknown columns/identifiers {sorted(unknown)}")
    print(f"{src}: {len(t_list)} transformation(s) validated (whitelist OK)")

# --- Gold entity config validation --------------------------------------------------------
# A gold YAML carries a top-level 'entity' key (vs 'source_name'): one YAML per gold
# aggregate. Everything structural is validated HERE so the framework can trust the
# config: catalog-relative two-part source tables (silver.sales -> <catalog>.silver.sales,
# keeping greenfield catalogs out of the YAML), unique aliases, join conditions as
# plain alias.col = alias.col equalities, grain/measure refs fully qualified, structured
# aggregates only (sum/count/avg/min/max), derived expressions over the measure OUTPUT
# names under the same TFN whitelist as silver transformations.
GOLD_AGG = {"sum", "count", "avg", "min", "max"}
_NAME_RE = _re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_TWO_PART_RE = _re.compile(r"^[A-Za-z_][A-Za-z0-9_]*\.[A-Za-z_][A-Za-z0-9_]*$")

def _bad(kind, ent, detail):
    return ValueError(f"gold {ent}: {kind} {detail}")

def validate_gold_entity(cfg):
    ent = cfg.get("entity")
    if not ent or not _NAME_RE.fullmatch(ent):
        raise _bad("entity name", ent, repr(ent))
    srcs = cfg.get("sources") or []
    if not srcs:
        raise _bad("sources", ent, "- at least one source table is required")
    aliases = set()
    for s in srcs:
        t = s.get("table")
        if not t or not _TWO_PART_RE.fullmatch(str(t)):
            raise _bad("source table", ent, f"{t!r} must be a two-part catalog-relative name like silver.sales")
        a = s.get("alias")
        if not a or not _NAME_RE.fullmatch(str(a)) or a in aliases:
            raise _bad("source alias", ent, f"{a!r} (must be unique, identifier-only)")
        aliases.add(a)
    for i, s in enumerate(srcs):
        if i == 0:
            continue
        ons = s.get("join") or []  # key is 'join' (a bare 'on:' would parse as boolean true in YAML 1.1)
        if not ons:
            raise _bad("join", ent, f"source {s['alias']} needs 'join' conditions (alias.col = alias.col)")
        for c in ons:
            if ";" in c or "--" in c or "`" in c or _re.search(r"\bselect\b", c, _re.I):
                raise _bad("join condition", ent, f"forbidden tokens in {c!r}")
            for side in [p.strip() for p in str(c).split("=")]:
                if not _TWO_PART_RE.fullmatch(side) or side.split(".")[0] not in aliases:
                    raise _bad("join side", ent, f"{side!r} must be alias.col with a declared alias")
        ao = s.get("as_of")
        if ao:
            for k in ("ts", "from", "to"):
                if not _TWO_PART_RE.fullmatch(str(ao.get(k) or "")) or str(ao[k]).split(".")[0] not in aliases:
                    raise _bad("as_of key", ent, f"{k}={ao.get(k)!r} must be alias.col with a declared alias")
    grain = cfg.get("grain") or []
    if not grain:
        raise _bad("grain", ent, "- at least one grain column is required")
    outs = set()
    for gc in grain:
        col = str(gc.get("col") or "")
        if not _TWO_PART_RE.fullmatch(col) or col.split(".")[0] not in aliases:
            raise _bad("grain ref", ent, f"{col!r} must be alias.col with a declared alias")
        as_ = gc.get("as") or col.split(".")[-1]
        if not _NAME_RE.fullmatch(str(as_)) or as_ in outs:
            raise _bad("grain output name", ent, f"{as_!r} (must be unique)")
        outs.add(as_)
    for m in cfg.get("measures") or []:
        col = str(m.get("col") or "")
        if not _TWO_PART_RE.fullmatch(col) or col.split(".")[0] not in aliases:
            raise _bad("measure ref", ent, f"{col!r} must be alias.col with a declared alias")
        if str(m.get("agg") or "").lower() not in GOLD_AGG:
            raise _bad("measure agg", ent, f"{m.get('agg')!r} not in {sorted(GOLD_AGG)}")
        if not _NAME_RE.fullmatch(str(m.get("as") or "")) or m.get("as") in outs:
            raise _bad("measure output name", ent, f"{m.get('as')!r} (must be unique)")
        outs.add(m["as"])
    for d in cfg.get("derived") or []:
        if not _NAME_RE.fullmatch(str(d.get("as") or "")) or d.get("as") in outs:
            raise _bad("derived output name", ent, f"{d.get('as')!r} (must be unique)")
        outs.add(d["as"])
        expr = str(d.get("expr") or "")
        if ";" in expr or "--" in expr or "`" in expr or _re.search(r"\bselect\b", expr, _re.I):
            raise _bad("derived expr", ent, d.get("as") + " - forbidden tokens")
        fns = {m.lower() for m in _re.findall(r"([A-Za-z_][A-Za-z0-9_]*)\s*\(", expr)}
        badf = fns - TFN_ALLOW
        if badf:
            raise _bad("derived expr", ent, d["as"] + f" - functions not allowed {sorted(badf)}")
        bare = _re.sub(r"'[^']*'", "''", expr)
        idents = set(_re.findall(r"[A-Za-z_][A-Za-z0-9_]*", bare))
        unknown = {i for i in idents if i not in outs and i.lower() not in TFN_ALLOW and i.lower() not in TFN_KEYWORDS}
        if unknown:
            raise _bad("derived expr", ent, d["as"] + f" - unknown columns/identifiers {sorted(unknown)}")
    for _spec in (list(grain) + list(cfg.get("measures") or []) + list(cfg.get("derived") or [])):
        _typ = str(_spec.get("type") or "")
        if _typ and not _re.fullmatch(r"[A-Za-z0-9_(), ]+", _typ):
            raise _bad("type", ent, f"{_typ!r} suspicious (identifiers, digits, (), commas, spaces only)")
    # --- optional sections: transformations / exclude / table_options / pii / history ---
    # transformations: typed pre-aggregation expressions on ONE source alias, referenced
    # downstream as alias.<as> (same function whitelist as silver transformations)
    _touts = set()
    for t in cfg.get("transformations") or []:
        _tsrc = str(t.get("source") or "")
        if _tsrc not in aliases:
            raise _bad("transformation", ent, f"source {_tsrc!r} must be a declared alias")
        _tas = str(t.get("as") or "")
        if not _NAME_RE.fullmatch(_tas) or f"{_tsrc}.{_tas}" in _touts:
            raise _bad("transformation output", ent, f"{_tsrc}.{_tas!r} (must be a unique identifier)")
        _touts.add(f"{_tsrc}.{_tas}")
        _texpr = str(t.get("expr") or "")
        if ";" in _texpr or "--" in _texpr or "`" in _texpr or _re.search(r"\bselect\b", _texpr, _re.I):
            raise _bad("transformation expr", ent, f"{_tsrc}.{_tas} - forbidden tokens")
        _tfns = {m.lower() for m in _re.findall(r"([A-Za-z_][A-Za-z0-9_]*)\s*\(", _texpr)}
        _tbad = _tfns - TFN_ALLOW
        if _tbad:
            raise _bad("transformation expr", ent, f"{_tsrc}.{_tas} - functions not allowed {sorted(_tbad)}")
        _ttyp = str(t.get("type") or "")
        if not _ttyp or not _re.fullmatch(r"[A-Za-z0-9_(), ]+", _ttyp):
            raise _bad("transformation type", ent, f"{_tas!r} required (identifiers, digits, (), commas, spaces only)")
    # exclude: columns dropped from a source BEFORE the join (base-column existence is
    # runtime knowledge; transformation outputs cannot be excluded)
    for s in srcs:
        _sal = str(s.get("alias"))
        for _ex in s.get("exclude") or []:
            _exs = str(_ex)
            if "." in _exs and _exs.split(".")[0] not in aliases:
                raise _bad("exclude", ent, f"{_exs!r} must reference a declared alias")
            if not _NAME_RE.fullmatch(_exs.split(".")[-1]):
                raise _bad("exclude", ent, f"{_exs!r} is not a column name")
            if f"{_sal}.{_exs.split('.')[-1]}" in _touts:
                raise _bad("exclude", ent, f"cannot exclude transformation output {_exs!r}")
    # table_options: cluster_by on output names; string:string Delta properties
    _topts = cfg.get("table_options") or {}
    if not isinstance(_topts, dict):
        raise _bad("table_options", ent, "must be a mapping")
    for _cb in _topts.get("cluster_by") or []:
        if str(_cb) not in outs:
            raise _bad("cluster_by", ent, f"{_cb!r} must be a grain/measure/derived output name")
    for _pk, _pv in (_topts.get("properties") or {}).items():
        if not _re.fullmatch(r"[A-Za-z0-9_.]+", str(_pk)) or not str(_pv) or any(_ch in str(_pv) for _ch in "'\""):
            raise _bad("table property", ent, f"{_pk!r}={_pv!r} (identifier key, simple string value)")
    # pii_columns: output name -> mask-catalog category (tags + read-time mask)
    for _pc, _pt in (cfg.get("pii_columns") or {}).items():
        if str(_pc) not in outs:
            raise _bad("pii_columns", ent, f"{_pc!r} must be a grain/measure/derived output name")
        if str(_pt) not in MASK_FN:
            raise _bad("pii_columns", ent, f"{_pc}: category {_pt!r} not in {sorted(MASK_FN)}")
    # --- AI-readiness metadata (required, strict): table description, per-output
    # descriptions, tags, primary key, and SCD mode. These make the gold table
    # self-describing for agentic AI / Genie / semantic models: the table carries a
    # COMMENT, every column a COMMENT and optional tags, the grain a NOT NULL +
    # informational PRIMARY KEY, and history one of:
    #   none | scd1  - current-state upsert (SCD Type 1, the default)
    #   snapshot     - append-only per-run <entity>__history copies
    #   scd2         - versioned rows in the table itself (_valid_from/_valid_to/_is_current)
    _hist = str(cfg.get("history") or "none").lower()
    if _hist not in ("none", "scd1", "snapshot", "scd2"):
        raise _bad("history", ent, f"{_hist!r} not supported (none | scd1 | snapshot | scd2)")
    # refresh mode: full = whole-source recompute (default); incremental = recompute
    # only grain keys with source _merged_ts past the entity watermark (hourly-friendly)
    _ref = str(cfg.get("refresh") or "full").lower()
    if _ref not in ("full", "incremental"):
        raise _bad("refresh", ent, f"{_ref!r} not supported (full | incremental)")
    def _chk_tags(scope, tags):
        if not isinstance(tags, dict):
            raise _bad(scope, ent, "tags must be a mapping of tag name -> simple string value")
        for _tk, _tv in tags.items():
            if not _NAME_RE.fullmatch(str(_tk)) or not str(_tv) or any(_ch in str(_tv) for _ch in "\"'"):
                raise _bad(scope, ent, f"tag {_tk!r}={_tv!r} (identifier key, quote-free string value)")
    _desc = str(cfg.get("description") or "").strip()
    if not _desc:
        raise _bad("description", ent, "- REQUIRED for AI readiness (becomes the table COMMENT)")
    _chk_tags("tags", cfg.get("tags") or {})
    _pk = [str(p) for p in (cfg.get("primary_key") or [])]
    for _p in _pk:
        if _p not in outs:
            raise _bad("primary_key", ent, f"{_p!r} must be a grain/measure/derived output name")
    if len(set(_pk)) != len(_pk):
        raise _bad("primary_key", ent, f"duplicate columns {_pk}")
    _cols = cfg.get("columns") or {}
    if not isinstance(_cols, dict):
        raise _bad("columns", ent, "must be a mapping of output name -> {description, tags}")
    _n_doc = 0
    for _cn in sorted(outs):
        _cs = _cols.get(_cn)
        if not isinstance(_cs, dict) or not str(_cs.get("description") or "").strip():
            raise _bad("columns", ent, f"'{_cn}' - description REQUIRED for AI readiness (columns.{_cn}.description)")
        _n_doc += 1
        _chk_tags(f"columns.{_cn}", _cs.get("tags") or {})
    print(f"gold {ent}: validated ({len(srcs)} source(s), {len(cfg.get('measures') or [])} measure(s), "
          f"{len(cfg.get('derived') or [])} derived, {len(cfg.get('transformations') or [])} transformation(s), "
          f"history={_hist}, {_n_doc}/{len(outs)} outputs documented, {len(cfg.get('tags') or {})} table tag(s), "
          f"pk={_pk or "grain"})")

def load_configs():
    """Read all YAML configs from the volume and MERGE into the control tables (idempotent).
    Source configs (top-level source_name) -> pipeline_configs; gold entity configs
    (top-level entity) -> gold_configs. Reloads never flip the active flag."""
    rows, gold_rows = [], []
    # scan root *.yaml plus the gold/ subfolder (conventional home for gold entity YAMLs)
    _files = [f for f in dbutils.fs.ls(CFG_VOL) if f.name.endswith(".yaml")]
    _files += [g for d in [f for f in dbutils.fs.ls(CFG_VOL) if f.isDir() and f.name.rstrip("/") == "gold"]
               for g in dbutils.fs.ls(d.path) if g.name.endswith(".yaml")]
    for f in _files:
        cfg = yaml.safe_load(open(_local(f.path)).read())
        if "entity" in cfg:
            validate_gold_entity(cfg)
            gold_rows.append((cfg["entity"], json.dumps(cfg), json.dumps(cfg.get("sources") or []),
                              json.dumps(cfg.get("grain") or []), f.path, True, datetime.datetime.now()))
            continue
        # source_type: files (default, landing-volume Auto Loader) | database (bronze is
        # a Lakeflow Connect CDC table the connector writes directly - framework file
        # ingestion is skipped; silver consumes the CDC table through the standard
        # contract). bronze.watermark_column names the connector change-timestamp column
        # that drives silver's incremental watermark (default _ingest_ts).
        _stype = str(cfg.get("source_type") or "files").lower()
        if _stype not in ("files", "database"):
            raise ValueError(f"{cfg.get('source_name')}: source_type {_stype!r} not supported (files | database)")
        if _stype == "database":
            _wm = str((cfg.get("bronze") or {}).get("watermark_column") or "_ingest_ts")
            if not _re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", _wm):
                raise ValueError(f"{cfg.get('source_name')}: bronze.watermark_column {_wm!r} must be a simple column name")
        # Latency tier: batch (default, hourly orchestration) | streaming (SDP AUTO CDC tier).
        # Declarative intent today — both tiers process through the same silver contract until
        # the streaming pipeline is provisioned; the registry records the declared tier.
        _proc = str(cfg.get("processing") or "batch").lower()
        if _proc not in ("batch", "streaming"):
            raise ValueError(f"{cfg.get('source_name')}: processing {_proc!r} not supported (batch | streaming)")
        _cver = cfg.get("config_version")
        if _cver is not None and str(_cver) != "1":
            raise ValueError(f"{cfg.get('source_name')}: config_version {_cver!r} not supported (this loader speaks version 1)")
        validate_transformations(cfg)
        rows.append((cfg["source_name"], json.dumps(cfg), json.dumps(cfg["business_keys"]),
                     json.dumps(cfg["pii_columns"]), json.dumps(cfg["quality_rules"]), f.path, True, datetime.datetime.now()))
    if rows:
        df = spark.createDataFrame(rows,
            "source_name string, config string, business_keys string, pii_columns string, quality_rules string, file_path string, active boolean, last_loaded_ts timestamp")
        df.createOrReplaceTempView("cfg_updates")
        spark.sql(f"""MERGE INTO {S_CONFIG}.pipeline_configs t USING cfg_updates s
            ON t.source_name = s.source_name
            WHEN MATCHED THEN UPDATE SET t.config = s.config, t.business_keys = s.business_keys,
              t.pii_columns = s.pii_columns, t.quality_rules = s.quality_rules,
              t.file_path = s.file_path, t.last_loaded_ts = s.last_loaded_ts
            WHEN NOT MATCHED THEN INSERT *""")
    if gold_rows:
        gdf = spark.createDataFrame(gold_rows,
            "entity string, config string, sources string, grain string, file_path string, active boolean, last_loaded_ts timestamp")
        gdf.createOrReplaceTempView("gold_updates")
        spark.sql(f"""MERGE INTO {S_CONFIG}.gold_configs t USING gold_updates s
            ON t.entity = s.entity
            WHEN MATCHED THEN UPDATE SET t.config = s.config, t.sources = s.sources,
              t.grain = s.grain, t.file_path = s.file_path, t.last_loaded_ts = s.last_loaded_ts
            WHEN NOT MATCHED THEN INSERT *""")
    # NOTE: active flag deliberately NOT updated on MATCHED — reloads never reactivate
    # sources deactivated in the control table. New YAMLs start active.
    # audit.source_registry: master inventory of every source, distinguishing FILE
    # sources (landing volume + Auto Loader bronze) from DATABASE sources (Lakeflow
    # Connect CDC tables the connector writes directly into bronze). Built from the
    # control table AFTER the MERGE so active flags are current; one row per source,
    # refreshed on every config load (the orchestration runs this loader hourly).
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {S_AUDIT}.source_registry (
      source_name STRING COMMENT 'Source name (bronze/silver table stem)',
      source_type STRING COMMENT 'files = landing-volume Auto Loader | database = Lakeflow Connect CDC table',
      bronze_target STRING, silver_target STRING, quarantine_target STRING,
      watermark_column STRING COMMENT 'Incremental watermark column: _ingest_ts (files) or the CDC change timestamp (database)',
      business_keys STRING, active BOOLEAN, updated_ts TIMESTAMP)""")
    try:  # existing deployments: add the declared latency tier (idempotent; no IF NOT EXISTS support)
        _have = {r.col_name for r in spark.sql(f"DESCRIBE TABLE {S_AUDIT}.source_registry").collect()}
        if "processing" not in _have:
            spark.sql(f"ALTER TABLE {S_AUDIT}.source_registry ADD COLUMN processing "
                      f"STRING COMMENT 'Declared latency tier: batch (hourly orchestration) | streaming (SDP AUTO CDC tier)'")
    except Exception:
        pass
    _regs = [(c["source_name"], str(c.get("source_type") or "files").lower(),
              bronze_target(c), silver_target(c), quarantine_target(c),
              str((c.get("bronze") or {}).get("watermark_column") or "_ingest_ts"),
              str(c.get("processing") or "batch").lower(),
              json.dumps(c.get("business_keys") or []), bool(r["active"]), datetime.datetime.now())
             for r in spark.sql(f"SELECT config, active FROM {S_CONFIG}.pipeline_configs").collect()
             for c in [json.loads(r["config"])]]
    _rd = spark.createDataFrame(_regs,
        "source_name string, source_type string, bronze_target string, silver_target string, quarantine_target string, watermark_column string, processing string, business_keys string, active boolean, updated_ts timestamp")
    _rd.createOrReplaceTempView("registry_updates")
    spark.sql(f"""MERGE INTO {S_AUDIT}.source_registry t USING registry_updates s
      ON t.source_name = s.source_name
      WHEN MATCHED THEN UPDATE SET *
      WHEN NOT MATCHED THEN INSERT *""")
    print(f"audit.source_registry refreshed ({len(_regs)} source(s))")

def get_active_configs():
    return [json.loads(r["config"]) for r in spark.sql(
        f"SELECT config FROM {S_CONFIG}.pipeline_configs WHERE active=true ORDER BY source_name").collect()]

def bronze_target(cfg):
    b = cfg.get("bronze") or {}
    return b.get("target_table", f"{S_BRONZE}.{cfg['source_name']}")

def silver_target(cfg):
    s = cfg.get("silver") or {}
    return s.get("target_table", f"{S_SILVER}.{cfg['source_name']}")

def quarantine_target(cfg):
    q = cfg.get("quarantine") or {}
    return q.get("target_table", f"{S_QUAR}.{cfg['source_name']}")

# Masking functions live in mdd_platform.config; extend MASK_FN mapping as needed.
# Governed tag policy on 'pii' key allows only: email, ssn, password, Account, phone.
MASK_FN = {"email": "mask_email", "phone": "mask_phone", "name": "mask_name",
           "street_address": "mask_full", "financial": "mask_full",
           "unique_identifier": "mask_full", "date_of_birth": "mask_dob"}
GOVERNED_PII_ALLOWED = {"email", "phone"}

spark.sql(f"""CREATE OR REPLACE FUNCTION {S_CONFIG}.mask_email(v STRING)
  RETURNS STRING RETURN CASE WHEN v IS NULL THEN NULL
    ELSE CONCAT(LEFT(SPLIT_PART(v,'@',1),2),'***@',SPLIT_PART(v,'@',2)) END""")
spark.sql(f"""CREATE OR REPLACE FUNCTION {S_CONFIG}.mask_phone(v STRING)
  RETURNS STRING RETURN CASE WHEN v IS NULL THEN NULL
    ELSE CONCAT('***-***-', RIGHT(regexp_replace(v,'[^0-9]',''), 4)) END""")
spark.sql(f"""CREATE OR REPLACE FUNCTION {S_CONFIG}.mask_name(v STRING)
  RETURNS STRING RETURN CASE WHEN v IS NULL THEN NULL ELSE CONCAT(LEFT(v,1),'***') END""")
spark.sql(f"""CREATE OR REPLACE FUNCTION {S_CONFIG}.mask_full(v STRING)
  RETURNS STRING RETURN CASE WHEN v IS NULL THEN NULL ELSE '***MASKED***' END""")

# Date-of-birth masking: returns a fixed sentinel date so the function is type-safe
# for DATE columns (string-returning masks cannot be applied to a DATE column).
spark.sql(f"""CREATE OR REPLACE FUNCTION {S_CONFIG}.mask_dob(v DATE)
  RETURNS DATE RETURN CASE WHEN v IS NULL THEN NULL ELSE DATE '1900-01-01' END""")

def silver_pii_targets(cfg):
    """Silver-facing targets for PII masking: current-state table + SCD2 history table when enabled.
    For scd2-only the current state is a VIEW over history, so only the physical history table is masked."""
    s_cfg = cfg.get("silver") or {}
    strategy = (s_cfg.get("merge_strategy") or cfg.get("merge_strategy") or "scd1").lower()
    hist = (s_cfg.get("scd2") or {}).get("target_table") or f"{silver_target(cfg)}_history"
    if strategy == "scd2":
        return [hist]
    if strategy == "scd1+scd2":
        return [silver_target(cfg), hist]
    return [silver_target(cfg)]

ensure_framework_tables()
load_configs()
n = spark.sql(f"SELECT count(*) FROM {S_CONFIG}.pipeline_configs WHERE active").collect()[0][0]
print(f"configs loaded: {n} active sources")

def _table_exists(t):
    """New sources: bronze/silver tables don't exist until the first pipeline run creates them."""
    return spark.catalog.tableExists(t)

def _has_column(t, col):
    """Table AND column must exist: a transformation-derived PII column (e.g. phone_digits) only
    exists after the first pipeline run creates it — defer + catch up then, same as missing tables."""
    return _table_exists(t) and col in spark.sql(f"SELECT * FROM {t} LIMIT 0").columns

deferred = []
for cfg in get_active_configs():
    src = cfg["source_name"]
    for col, ptype in cfg["pii_columns"].items():
        tags = [f"'pii_type'='{ptype}'", "'sensitivity'='high'"]
        if ptype in GOVERNED_PII_ALLOWED:
            tags.append(f"'pii'='{ptype}'")
        # Quarantine rows carry the same PII as silver — mask + tag them too.
        # Masks apply at READ time, so the pipeline's quarantine writes are unaffected.
        # Transformation-derived columns (silver-only) never land in quarantine — skip it.
        t_cols = {t["column"] for t in ((cfg.get("silver") or {}).get("transformations") or [])}
        s_excluded = set(((cfg.get("silver") or {}).get("exclude_columns") or []))
        # excluded columns don't land in silver/history — skip their silver targets (quarantine + bronze still governed)
        for tgt in (([] if col in s_excluded else silver_pii_targets(cfg))
                    + ([] if col in t_cols else [quarantine_target(cfg)])):
            if _has_column(tgt, col):
                spark.sql(f"""ALTER TABLE {tgt} ALTER COLUMN `{col}` SET TAGS ({', '.join(tags)})""")
                spark.sql(f"""ALTER TABLE {tgt} ALTER COLUMN `{col}` SET MASK {S_CONFIG}.{MASK_FN[ptype]}""")
            else:
                deferred.append(f"{src}: {tgt}.{col}")
        # Bronze keeps raw values (pipeline reads bronze to build silver) — PII is governed by tags.
        # Transformation-derived columns (e.g. phone_digits) are silver-only — never land in bronze.
        if col in {t["column"] for t in ((cfg.get("silver") or {}).get("transformations") or [])}:
            pass
        elif _has_column(bronze_target(cfg), col):
            btags = ", ".join([f"'pii_type'='{ptype}'", "'sensitivity'='high'" ] +
                              ([f"'pii'='{ptype}'"] if ptype in GOVERNED_PII_ALLOWED else []))
            spark.sql(f"""ALTER TABLE {bronze_target(cfg)} ALTER COLUMN `{col}` SET TAGS ({btags})""")
        else:
            deferred.append(f"{src}: {bronze_target(cfg)}.{col}")
print("PII tags + masks applied to silver (incl. SCD2 history) + quarantine; PII tags applied to bronze raw columns")
if deferred:
    print(f"PII DEFERRED for {len(deferred)} column(s) — target table(s)/column(s) not created yet "
          f"(normal for a new source or a transformation-derived column before its first pipeline run; "
          f"re-run the config loader after that run to catch up):")
    for d in deferred:
        print("  -", d)

# --- Gold PII: tags (+ read-time masks where the column type allows) on gold outputs ---
_gdeferred = []
for gcfg in [json.loads(r["config"]) for r in spark.sql(
        f"SELECT config FROM {S_CONFIG}.gold_configs WHERE active ORDER BY entity").collect()]:
    _gent, _gtgt = gcfg["entity"], f"{S_GOLD}.{gcfg['entity']}"
    for col, ptype in (gcfg.get("pii_columns") or {}).items():
        if _has_column(_gtgt, col):
            _gtags = [f"'pii_type'='{ptype}'", "'sensitivity'='high'"]
            if ptype in GOVERNED_PII_ALLOWED:
                _gtags.append(f"'pii'='{ptype}'")
            try:
                spark.sql(f"""ALTER TABLE {_gtgt} ALTER COLUMN `{col}` SET TAGS ({', '.join(_gtags)})""")
            except Exception as _ge:
                print(f"gold {_gent}: tag {col} failed - {str(_ge)[:150]}")
            try:
                spark.sql(f"""ALTER TABLE {_gtgt} ALTER COLUMN `{col}` SET MASK {S_CONFIG}.{MASK_FN[ptype]}""")
            except Exception as _ge:
                print(f"gold {_gent}: mask on {col} skipped (column type or permission) - {str(_ge)[:120]}; column tags still govern access")
        else:
            _gdeferred.append(f"gold {_gent}: {_gtgt}.{col}")
print("gold PII: tags + masks applied to gold outputs")
if _gdeferred:
    print(f"gold PII DEFERRED for {len(_gdeferred)} column(s) - gold table not built yet "
          f"(caught up on the next loader run after the first pipeline build):")
    for d in _gdeferred:
        print("  -", d)
