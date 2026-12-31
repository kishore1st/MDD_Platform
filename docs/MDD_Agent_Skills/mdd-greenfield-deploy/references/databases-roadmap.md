# Database Sources (SHIPPED — native CDC via `source_type: database`)

Databases are a first-class source type, E2E-verified on the reference platform: a Lakeflow Connect CDC pipeline lands change rows **directly into `bronze.<source>`** — the same one-bronze standard as file sources — and the entire silver/gold machinery runs unchanged. No landing files, no framework edits.

## How it works (shipped)

- YAML keys: `source_type: database` and `bronze.watermark_column` (simple column identifier; default `_commit_timestamp`). `source_path`/`format` are NOT required for database sources. Reference template: `source_configs/db_customers.yaml`.
- The Lakeflow Connect CDC pipeline (UC connection — credentials never in YAML or notebooks) owns `bronze.<source>` and writes change rows with connector metadata (`_change_type`, `_commit_timestamp`).
- Framework behavior: the bronze loop SKIPS database sources; `process_silver` DEFERS (success run_log row, no failure noise) until the CDC table exists; then it reads past-watermark rows and normalizes CDC columns to the standard contract (`_ingest_ts` = change timestamp, file-metadata columns NULL, same `_row_hash` formula) — DQ, PII, dedup (latest change version wins), SCD MERGE, and watermark advance are identical to the file path.
- `audit.source_registry` (MERGE-refreshed on every config load) is the master inventory: source_type, layer targets, watermark_column, business_keys, active.

## Deploying a database source (greenfield)

1. Create the UC connection (host/port/credentials) for the source database.
2. Create the Lakeflow Connect ingestion pipeline; destination = `<catalog>.bronze.<source>`.
3. Drop the source YAML into the config volume (source_type, watermark_column, columns, business_keys, DQ, PII — same as any source) and run the config loader.
4. The framework defers silver until the connector's first write lands — no sequencing dependency.

## Alternatives (when CDC-direct is not available)

- External export job (Airflow/Glue/JDBC/database dump) → the landing volume as CSV/JSON: the YAML stays a standard file source; the framework's `_row_hash` + MERGE machinery turns full snapshots into incremental SCD naturally.

## Security

- Credentials live ONLY in the UC connection — never in YAML configs, never in notebooks.
- PII arriving from databases is masked/tagged by the same loader machinery once silver builds — declare `pii_columns` in the YAML as with any source.
