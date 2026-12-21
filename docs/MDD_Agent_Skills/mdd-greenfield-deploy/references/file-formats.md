# Source File Formats: CSV, JSON, XLSX, XML

The framework's sacred contract is the **landing folder**: `/Volumes/<catalog>/landing/source_files/<source_name>/`. The pipeline (Auto Loader) only ever sees files there. Whatever lands - raw drops or converter output - flows through the standard YAML machinery: DQ rules, PII masking, SCD1/SCD2, quarantine, ops views. Format support is therefore a landing question, not a framework rewrite.

## CSV (native, the reference)

```yaml
source_name: src_010_example
source_path: /Volumes/<catalog>/landing/source_files/src_010_example
format: csv
options: {header: 'true', delimiter: ','}
columns:
- {name: customer_id, type: string, length: 20}
business_keys: [customer_id]
```

Bronze lands raw STRING (drift goes to `_rescued_data`); types are enforced silver-up. See `mdd-lakehouse-framework` for the full YAML reference.

## JSON (native)

```yaml
format: json
options: {}          # multiLine: 'true' only if files wrap arrays
```

- Auto Loader reads JSON directly; everything else in the framework is unchanged.
- One record per line (JSON Lines) is preferred: no `multiLine` option needed, streams well.
- Nested objects/arrays land as STRING/struct in bronze; use whitelisted silver transformations to promote fields you need.
- Files whose records cannot be parsed are rescued into `_rescued_data` - never lost.

## XLSX (converter pattern)

Auto Loader cannot read Excel. Convert per sheet to CSV in the landing folder; keep the YAML as `format: csv`.

- Converter = small scheduled or file-arrival-triggered job OUTSIDE the framework (serverless python + pandas/openpyxl).
- Naming: write `<original_name>_sheet_<n>.csv` (or one CSV per sheet named after the sheet).
- Idempotency: overwrite the converted CSVs for the same source workbook each run; the pipeline's checkpoint means only NEW files get ingested - a new conversion timestamp/filename per batch is required for incremental ingestion, so embed the arrival timestamp in converted filenames.
- Precautions: multiple header rows, merged cells, hidden columns - flatten in the converter, not in YAML.
- The YAML columns must describe the FLATTENED CSV, not the workbook.

## XML (converter pattern)

No native XML support in serverless Auto Loader/read_files. Preferred: convert at landing.

- Flat row-oriented XML: parse with a small python converter (xml.etree / lxml) into CSV or JSON Lines; a repeating record element maps to one row.
- Nested/complex XML: convert to JSON Lines (nesting survives as strings/structs) rather than flattening prematurely.
- If a classic cluster with the spark-xml library is acceptable, a pre-processing notebook can read XML and write CSV/JSON to landing - but keep the framework itself format-agnostic; the landing contract wins.
- Name converted files with an arrival timestamp so each batch is a new file for Auto Loader.

## Invariants (all formats)

1. Framework only sees the landing folder; converters run outside and upstream of it.
2. Bronze always lands STRING + `_rescued_data`; type enforcement and DQ happen silver-up, post-transformation.
3. PII, business keys, merge strategy, quality rules are format-independent - they apply to whatever the YAML columns declare.
4. New converted files must be NEW FILES (new filename per batch) for Auto Loader incremental pickup.
5. Onboard each format exactly like CSV: YAML -> config volume -> files (converted) -> next orchestration run ingests; re-run Ops View Builders to include the source in views.

## Databases (later extension)

Not a file format - see [databases-roadmap.md](databases-roadmap.md). Once a database source lands as files in the landing volume, this file's contract applies unchanged.
