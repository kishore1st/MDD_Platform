---
name: mdd-lakehouse-framework
description: Build, onboard, and extend the MDD metadata-driven lakehouse platform (bronze/silver/quarantine, YAML configs, PII masking/tagging, DQ rules, SCD1/SCD2, schema-evolution runbooks, ops views/alerts). Read when onboarding a new data source, writing or editing an MDD YAML config, running the config loader or runbooks, or extending the framework to new source types such as JSON, Excel, or databases.
---

# MDD Metadata-Driven Lakehouse Framework

A proven, production-audited pattern (verified E2E on 8 sources, incl. SCD2, transformations, exclusions, PII masking, schema evolution). One YAML config per source drives the whole lifecycle; **no code changes to add a source**.

## Platform map

- Catalog `mdd_platform`; schemas: `config` (control table `pipeline_configs` + volumes `config_files`/`checkpoints`), `bronze`, `silver`, `quarantine`, `audit` (`run_log`, `dq_metrics`, `silver_watermarks`), `ops` (union views + costing views + metric view).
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
format: csv                # csv | json (see "New source formats")
options: {header: 'true', delimiter: ','}
columns:                  # declared columns; bronze stores all as STRING
- {name: customer_id, type: string, length: 20}
business_keys: [customer_id]
pii_columns: {email: email, phone: phone, full_name: name}
quality_rules:            # evaluated post-transformation
- {name: id_not_null, rule: not_null, column: customer_id}
- {name: email_format, rule: regex, column: email, pattern: '^...$'}
- {name: amount_range, rule: range, column: amount, min: 0.0, max: 100000.0}
- {name: status_allowed, rule: allowed, column: status, values: [pending, shipped]}
silver:
  merge_strategy: scd1    # scd1 | scd2 | scd1+scd2
  transformations:         # whitelisted exprs only; target must not collide with an existing column
  - {column: full_name_norm, type: string, expr: upper(trim(full_name))}
  exclude_columns: [raw_notes]   # kept in bronze/quarantine/hash; cannot be keys or transformation targets
```

## Schema changes

Never hand-edit tables or YAML out-of-band. Use the **Schema Evolution Runbook** actions: `REVIEW` (drift check — use DESCRIBE; `information_schema` reports varchar as string), `ADD`, `ALTER_WIDEN` (size/type widening only — datatype changes are refused), `RENAME`, `DROP` (route-only), `ADD_RULES` (append-only DQ rules). Every action runs loader + PII catchup and is idempotent.

## New source formats

- **JSON — native.** Set `format: json` (+ options if needed). Auto Loader handles schema inference; everything else in the framework is unchanged. Bronze still lands STRING — silver type enforcement applies as usual.
- **Excel — needs a conversion step** (Auto Loader does not read .xlsx). Preferred pattern: a small converter task (e.g. pandas/openpyxl) writes each sheet to CSV in the source's landing folder; the MDD YAML stays `format: csv` with `options: {header: 'true'}`. Keep the converter outside the framework — the landing-folder contract is what matters. This pattern is recommended, not yet proven in this platform.
- **Databases — land files, keep the framework unchanged.** Options in order of preference: (a) a managed **Lakeflow Connect** ingestion pipeline writing into a UC volume/landing path (reuses the same drop-folder contract; handles credentials/CDC extraction), (b) external export (Airflow/Glue/JDBC job) to the landing volume as CSV/JSON, (c) Lakehouse Federation for query-only sources that must NOT be materialized (do not push batch ingestion through federation). Once data lands as files, the existing YAML/DQ/PII/SCD machinery applies unchanged.

## Ops & governance quick facts

- PII masking is read-time (UC column masks): every read of silver/quarantine/history PII columns returns masked values; the pipeline is unaffected (hash-based merges, bronze raw).
- Governed `pii` tag key allows only `email`/`phone`; all PII columns also get `pii_type` + `sensitivity=high`.
- Ops union views are generated from the control table — re-run builders after onboarding.
- Alerts: watermark staleness (>2h), DQ quarantine rate (>5%/24h), run failures, bronze rescue warnings.

## Deployment

The platform exports as a Declarative Automation Bundle (databricks.yml + resources/): Deploy Prep captures views/configs; Target Setup provisions a new workspace; Target Smoke Test verifies; Target Cleanup tears down. Job IDs are workspace-specific — resolve jobs by **name** in code (see the costing views fix), never hardcode IDs. **Multi-client:** the bundle takes a `catalog_name` variable (default `mdd_platform`) — deploy with `--var catalog_name=<client_catalog>`. Target Setup creates the catalog under that name and substitutes it (plus the target job IDs) into the YAML configs, captured views, metric views, every deployed notebook, and the Ops Dashboard file; alert queries use `${var.catalog_name}` natively. Run `bundle validate` from an exported local checkout (`workspace export-dir` produces the `.py` notebook sources the job tasks reference).
