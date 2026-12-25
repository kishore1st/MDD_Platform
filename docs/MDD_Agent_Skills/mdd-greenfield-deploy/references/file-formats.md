# Source File Formats: CSV, JSON, XLSX, XML

The framework's sacred contract is the **landing folder**: `/Volumes/<catalog>/landing/source_files/<source_name>/`. The pipeline (Auto Loader) only ever sees files there. Whatever lands - raw drops or converter output - flows through the standard YAML machinery: DQ rules, PII masking, SCD1/SCD2, quarantine, ops views. Format support is therefore a landing question, not a framework rewrite. With the **universal YAML design**, ONE config per source accepts every format in that source's folder — mixed CSV/JSON/XML/Excel files land in one bronze/silver/quarantine set. Reader options do the work: `delimiter: 'auto'`, `multiLine`, `header_rows`, `row_tag`.

## CSV (native, the reference)

```yaml
source_name: src_010_example
source_path: /Volumes/<catalog>/landing/source_files/src_010_example
format: csv
options: {header: 'true', delimiter: 'auto'}
columns:
- {name: customer_id, type: string, length: 20}
business_keys: [customer_id]
```

Bronze lands raw STRING (drift goes to `_rescued_data`); types are enforced silver-up. See `mdd-lakehouse-framework` for the full YAML reference.

**Header-contract verification (pre-parse guard).** Before parsing, the file's header tokens are matched against the YAML `columns` (case-insensitive, position-independent set). Below `bronze.exception_rules.min_header_match_pct` (default 75.0) the file is rejected BEFORE parsing — no compute spend — and logged twice: a `[HEADER_MISMATCH]` `audit.run_log` row and a forensic `audit.header_mismatches` row (file header line, matched/contract columns, match %, threshold). Other files in the same source still process. At/above the threshold the CSV is read name-aligned (generic `c_0..c_n` schema projected by column name: missing → NULL, extras ignored), so shuffled or reordered headers map correctly; headerless files keep the positional read.

## JSON (native)

```yaml
format: json
options: {}          # multiLine: 'true' only if files wrap arrays
```

- Auto Loader reads JSON directly; everything else in the framework is unchanged.
- One record per line (JSON Lines) is preferred: no `multiLine` option needed, streams well.
- Nested objects/arrays land as STRING/struct in bronze; use whitelisted silver transformations to promote fields you need.
- Files whose records cannot be parsed are rescued into `_rescued_data` - never lost.

## XLSX (native via `header_rows`; converter as fallback)

Standard Excel sheets read natively with the universal YAML: set `header_rows: <n>` in `options` to skip pre-header rows (title/KPI rows above the real header).

- Fallback converter (exotic layouts only — merged cells, hidden columns, per-sheet flattening): a small scheduled or file-arrival-triggered job OUTSIDE the framework (serverless python + pandas/openpyxl) writes each sheet to CSV in the landing folder; the YAML stays `format: csv`.
- Idempotency: overwrite the converted CSVs for the same source workbook each run; the pipeline's checkpoint means only NEW files get ingested - a new conversion timestamp/filename per batch is required for incremental ingestion, so embed the arrival timestamp in converted filenames.
- The YAML columns must describe the FLATTENED file, not the workbook.

## XML (native via `row_tag`; converter as fallback)

Row-oriented XML reads natively with the universal YAML: set `row_tag: <element>` in `options` to name the repeating record element.

- Nested/complex XML: convert to JSON Lines (nesting survives as strings/structs) rather than flattening prematurely — the converter runs outside the framework, upstream of the landing folder.
- If a classic cluster with the spark-xml library is acceptable, a pre-processing notebook can read XML and write CSV/JSON to landing - but keep the framework itself format-agnostic; the landing contract wins.
- Name converted files with an arrival timestamp so each batch is a new file for Auto Loader.

## Invariants (all formats)

1. Framework only sees the landing folder; converters run outside and upstream of it.
2. Bronze always lands STRING + `_rescued_data`; type enforcement and DQ happen silver-up, post-transformation.
3. PII, business keys, merge strategy, quality rules are format-independent - they apply to whatever the YAML columns declare.
4. New converted files must be NEW FILES (new filename per batch) for Auto Loader incremental pickup.
5. Onboard each format exactly like CSV: YAML -> config volume -> files (converted if needed) -> next orchestration run ingests; re-run Ops View Builders to include the source in views.
6. Header contract: files must match >= `bronze.exception_rules.min_header_match_pct` (default 75%) of the declared column names (case-insensitive, position-independent). Below it they are rejected pre-parse with full forensics (`audit.header_mismatches`, `ops.v_header_mismatches`, dashboard tile, rejection alert).

## Databases (later extension)

Not a file format - see [databases-roadmap.md](databases-roadmap.md). Once a database source lands as files in the landing volume, this file's contract applies unchanged.
