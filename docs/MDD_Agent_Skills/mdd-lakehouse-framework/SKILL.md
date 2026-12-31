---
name: mdd-lakehouse-framework
description: Build, onboard, and extend the MDD metadata-driven lakehouse platform (bronze/silver/quarantine, YAML configs, PII masking/tagging, DQ rules, SCD1/SCD2, schema-evolution runbooks, ops views/alerts). Read when onboarding a new data source, writing or editing an MDD YAML config, running the config loader or runbooks, or extending the framework to new source types such as JSON, Excel, or databases.
---

# MDD Metadata-Driven Lakehouse Framework

A proven, production-audited pattern (verified E2E on 7 multi-format sources, incl. SCD2, transformations, exclusions, PII masking, schema evolution, header-contract verification). **One universal YAML per source** drives the whole lifecycle — a source's landing folder may mix CSV/JSON/XML/Excel/Parquet and lands in ONE bronze/silver/quarantine set; **no code changes to add a source**.

## Platform map

- Catalog `mdd_platform`; schemas: `config` (control tables `pipeline_configs` + `gold_configs`, volumes `config_files`/`checkpoints`), `bronze`, `silver`, `quarantine`, `gold` (config-driven marts + SCD2/snapshot history + `<entity>_metrics` metric views), `audit` (`run_log`, `dq_metrics`, `silver_watermarks`, `gold_watermarks`, `header_mismatches`, `sm_registry`, `sm_smoke`, `source_registry`), `ops` (union + costing views + metric views, incl. `v_header_mismatches` rejection forensics and `v_gold_lineage` silver→gold lineage checks).
- Core notebooks: **MDD Metadata-Driven Pipeline Framework** (the hourly pipeline), **MDD Config Loader** (config load + PII governance), **MDD Schema Evolution Runbook**, **MDD On-Demand Runbook** (single-source load / rebuild), **MDD Ops View Builders** (nightly view regen), **MDD Platform Maintenance** (OPTIMIZE+VACUUM).
- Full artifact catalog with stage tables and live evidence: `/Workspace/MDD_DataPlatform/MDD_Platform_Artifact_Catalog_and_Architecture.md` — read it first when working in the workspace that has it.

## Core invariants (never break these)

1. **Bronze lands raw STRING** (+ Auto Loader `_rescued_data`); types enforced from silver up — drift never crashes ingestion.
2. **`_row_hash` computed at bronze ingest** over configured columns → silver merges detect updates by hash, never by reading PII values.
3. **Control table is the runtime source of truth.** Reloads are idempotent MERGEs and NEVER re-flip the `active` flag; new YAMLs start active.
4. **PII:** masks (read-time) + tags on silver/history/quarantine; bronze gets tags only (raw needed by the pipeline). PII types → mask functions: email/phone/name/street_address/financial.
5. **DQ rules evaluate post-transformation** and may reference config columns and derived columns. Quarantine rows carry `_failed_rules` (exact attribution).
6. **Transformation expressions are whitelist-validated** (configs are metadata, never arbitrary SQL).
7. **Idempotency everywhere**: Auto Loader checkpoints + silver watermarks make re-runs no-ops; all runbook actions idempotent and `dry_run`/`confirm` gated.

## Onboarding a new source (proven runbook)

1. Write `src_XXX_<name>.yaml` into `/Volumes/<cat>/config/config_files/` (template below) and create the landing folder `/Volumes/<cat>/landing/source_files/src_XXX_<name>/`.
2. Run the **Config Loader** (it validates transformations; prints deferred PII for not-yet-created tables).
3. Run the pipeline (hourly job, or On-Demand Runbook `mode=load` for one source) — first run creates bronze/silver/quarantine.
4. Re-run the **Config Loader** to catch up deferred PII masks/tags.
5. Re-run the Ops View Builders (or wait for the nightly refresh) so the new source appears in ops views/dashboard.
6. Verify: `audit.run_log` (read/quarantined/merged), `audit.dq_metrics` per rule, quarantine rows' `_failed_rules`, and a REVIEW drift check.

## YAML reference

```yaml
source_name: src_010_example
source_path: /Volumes/<cat>/landing/source_files/src_010_example
format: csv                # any landed format (see "Source formats (universal YAML)")
options: {header: 'true', delimiter: 'auto'}   # 'auto' sniffs CSV delimiters; multiLine (array JSON), header_rows (Excel), row_tag (XML) tune the reader
columns:                  # declared columns; bronze stores all as STRING
- {name: customer_id, type: string, length: 20}
business_keys: [customer_id]
pii_columns: {email: email, phone: phone, full_name: name}
quality_rules:            # evaluated post-transformation
- {name: id_not_null, rule: not_null, column: customer_id}
- {name: email_format, rule: regex, column: email, pattern: '^...$'}
- {name: amount_range, rule: range, column: amount, min: 0.0, max: 100000.0}
- {name: status_allowed, rule: allowed, column: status, values: [pending, shipped]}
bronze:
  exception_rules:            # ingestion guards (all optional; defaults shown)
    min_header_match_pct: 75.0   # CSV header-contract threshold - below it the file is rejected BEFORE parsing
    max_rescued_pct: 25.0        # rescued-rows share guard (on_exceed: warn | fail)
silver:
  merge_strategy: scd1    # scd1 | scd2 | scd1+scd2
  transformations:         # whitelisted exprs only; target must not collide with an existing column
  - {column: full_name_norm, type: string, expr: upper(trim(full_name))}
  exclude_columns: [raw_notes]   # kept in bronze/quarantine/hash; cannot be keys or transformation targets
```

## Schema changes

Never hand-edit tables or YAML out-of-band. Silver: use the **Schema Evolution Runbook** actions: `REVIEW` (drift check — use DESCRIBE; `information_schema` reports varchar as string), `ADD` (golden path: YAML entry + per-layer idempotent `ALTER ADD COLUMN`; bronze/quarantine stay raw STRING, silver/history typed), `ALTER_WIDEN` (size/type widening only — narrowing is refused), `RENAME`, `DROP` (route-only), `ADD_RULES` (append-only DQ rules). Every action runs loader + PII catchup and is idempotent. Derived/transformation columns backfill NATIVELY via the framework's `BACKFILL_TRANSFORMS` (DESCRIBE-driven idempotent ALTER + `UPDATE ... WHERE col IS NULL` over all existing rows; `[TRANSFORM_BACKFILL]` run_log row); new source columns flow forward from the silver watermark (full historical recovery = runbook `rebuild`). **Gold needs no runbook**: `process_gold` compares the configured outputs against the mart's columns and, on any schema change, rebuilds the mart from scratch — cold-start full-grain recompute in the same run (watermark semantics preserved) — then MERGEs. Gold is derived and rebuildable by design.

## Gold layer & multi-source joins

- One `gold_configs` entity = one mart. `sources` is a list — verified with 2, scales to N (e.g. 10 tables): each entry `{table: silver.x, alias: x, join: ["x.k = y.k", ...], exclude: [cols]}`; `grain`, `measures` (`agg/col/as/type`), and `derived` expressions define the outputs. Optional per-source `transformations` cast typed helper columns pre-aggregation; `as_of {ts, from, to}` gives SCD2 point-in-time joins.
- **Column selection is inherent**: only columns referenced by grain/measures/derived/transformations flow into the mart — unreferenced join-input columns never reach it. `exclude` prunes join inputs further. No code changes for any N-source entity.
- `refresh: incremental` recomputes only grain keys whose sources changed (`_merged_ts` > `audit.gold_watermarks`); `refresh: full` recomputes everything. SCD1 / SCD2 / snapshot history per entity; exact-replace MERGE (update / insert / not-matched-by-source delete).
- `ops.v_gold_lineage` cross-checks every entity's configured silver sources against UC's observed lineage (30d window): `lineage_status = missing` = config drift or a source not feeding the mart; surfaced as a counter + table on the dashboard's Gold page.

## New source formats

- **One YAML accepts every landed format.** Reader `options` do the work: `delimiter: 'auto'` (sniffs CSV delimiters), `multiLine: 'true'` (array-wrapped JSON), `header_rows: <n>` (Excel pre-header rows), `row_tag: <element>` (row-oriented XML). Mixed CSV+JSON+Parquet folders proven E2E into one bronze/silver/quarantine set per source.
- **CSV header-contract verification (dollars-saving guard).** Before parsing, each file's header tokens are matched against the declared `columns` as a case-insensitive, position-independent SET. Below `bronze.exception_rules.min_header_match_pct` (default 75.0) the file is rejected BEFORE parsing — no compute spent — leaving a `[HEADER_MISMATCH]` `run_log` row (other files in the source still process; if all are rejected the stage exits cleanly) plus a forensic row in `audit.header_mismatches` (file header line, matched/contract columns, match %, threshold). At/above threshold the CSV is read NAME-ALIGNED: a generic `c_0..c_n` schema sized to the actual header width, projected by column name (missing → NULL, extras ignored) — shuffled/reordered headers map correctly. Headerless files keep the legacy positional read.
- **Converter pattern — fallback only** for layouts Auto Loader cannot read (exotic multi-sheet Excel, deeply nested XML): convert to CSV/JSON Lines upstream of the landing folder. The landing-folder contract still wins.
- **Databases — native CDC via `source_type: database` (shipped, E2E-verified).** A managed **Lakeflow Connect** CDC pipeline (UC connection — credentials never in YAML or notebooks) writes change rows directly into `bronze.<source>` — the same one-bronze standard as file sources. The YAML declares `source_type: database` + `bronze.watermark_column` (CDC commit-ts column, default `_commit_timestamp`); `source_path`/`format` are not required. The bronze loop skips the source (the connector owns bronze), `process_silver` defers until the CDC table exists, then normalizes CDC columns to the standard contract (`_ingest_ts` = change time, file-metadata columns NULL, same `_row_hash`) — DQ, PII, dedup (latest change wins), SCD MERGE, watermark advance all identical to the file path. Reference template: `source_configs/db_customers.yaml`; master inventory: `audit.source_registry`. Fallbacks: external export to the landing volume as CSV/JSON (standard file YAML); Lakehouse Federation for query-only sources — never push batch ingestion through it.

## Ops & governance quick facts

- PII masking is read-time (UC column masks): every read of silver/quarantine/history PII columns returns masked values; the pipeline is unaffected (hash-based merges, bronze raw).
- Governed `pii` tag key allows only `email`/`phone`; all PII columns also get `pii_type` + `sensitivity=high`.
- Ops union views are generated from the control table — re-run builders after onboarding.
- Alerts: watermark staleness (>2h), DQ quarantine rate (>5%/24h), run failures, bronze rescue warnings. Header-mismatch rejections additionally trip the bronze rescue-warnings alert and a dedicated hourly rejection alert in the reference workspace; they are visible via `ops.v_header_mismatches` and the dashboard's Schema Drift & Rescue page.

## Deployment

The platform exports as a Declarative Automation Bundle (databricks.yml + resources/): Deploy Prep captures views/configs; Target Setup provisions a new workspace; Target Smoke Test verifies; Target Cleanup tears down. Job IDs are workspace-specific — resolve jobs by **name** in code (see the costing views fix), never hardcode IDs. **Multi-client:** the bundle takes a `catalog_name` variable (default `mdd_platform`) — deploy with `--var catalog_name=<client_catalog>`. Target Setup creates the catalog under that name and substitutes it (plus the target job IDs) into the YAML configs, captured views, metric views, every deployed notebook, and the Ops Dashboard file; alert queries use `${var.catalog_name}` natively. Run `bundle validate` from an exported local checkout (`workspace export-dir` produces the `.py` notebook sources the job tasks reference).

Deploy-time config sync: the deploy workflow runs the config loader immediately after `bundle deploy` (`databricks.yml` deploy step; README Step 3.5), so promoted YAML contract changes reach the control table at deploy time instead of at the next hourly orchestration run.
