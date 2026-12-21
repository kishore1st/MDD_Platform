# Database Sources Roadmap (planned extension)

Databases are not a new format for the framework - they are a new PRODUCER of landing files. Keep the framework format-agnostic; solve extraction at the landing boundary. Options in order of preference:

## Option A - Lakeflow Connect (managed, preferred)

- Use a managed Lakeflow Connect ingestion pipeline for the database source (MySQL, PostgreSQL, SQL Server, Oracle, MongoDB, and SaaS sources like Salesforce/Workday/ServiceNow have managed connectors).
- Point the connector's destination at the client catalog so data lands in Unity Catalog (a landing volume path or a staging table); export/schedule it to write into `/Volumes/<catalog>/landing/source_files/<source_name>/` as CSV/JSON, or land to a staging table and add a small export task.
- Handles credentials, CDC, incremental syncs - zero custom code.
- The MDD YAML then describes the landed data exactly like a file source: DQ, PII, SCD1/SCD2, quarantine all apply unchanged.

## Option B - External export job to the landing volume

- The client's existing tool (Airflow, Glue, JDBC script, database dump job) exports tables incrementally to CSV/JSON in the source's landing folder.
- Timestamp filenames per batch (new files = incremental pickup).
- Works for any database engine with no Databricks-side privileges on the source.

## Option C - Lakehouse Federation (query-only, do NOT ingest through it)

- For sources that must stay live and must NOT be materialized: create a foreign catalog and query directly.
- Do NOT push scheduled batch ingestion through federation - it re-queries the source on every run. Materialization belongs to Options A/B.

## CDC / change data capture

- Prefer a managed connector with CDC support (Lakeflow Connect) writing change files; merge semantics then map to the source's `merge_strategy` (scd1/scd2) as usual.
- If only full snapshots are exportable, land each snapshot as a new dated file - the framework's `_row_hash` + MERGE machinery turns snapshots into incremental SCD naturally.

## Security

- Database credentials live ONLY in the connector / export job (Databricks secrets or the connector's own secret scope) - never in YAML configs, never in notebooks.
- PII arriving from databases is masked/tagged by the same loader machinery once it lands - declare pii_columns in the YAML as with any source.

## Sequencing

1. Prove the file formats first (CSV/JSON/XLSX/XML - see [file-formats.md](file-formats.md)).
2. Pick one pilot database source; prefer Option A if a managed connector exists.
3. Land pilot data in the source's landing folder; onboard with a standard YAML; validate with the smoke-test pattern (run_log all-success, silver rows > 0, PII masked).
4. Roll out remaining database sources - each is a YAML + a connector/export config, never a framework change.
