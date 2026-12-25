# Source configs (universal YAML, version-controlled)

Authoritative copies of the active per-source pipeline configs served from
`/Volumes/<catalog>/config/config_files/<source>.yaml` (Vulcan_MDD today).

Each YAML is the SINGLE universal config for its source - one options block
supports every landing format, no per-format edits:

    options:
      header: 'true'      # csv
      delimiter: 'auto'   # csv: comma/pipe/tab/semicolon sniffed per file
      multiLine: 'true'   # csv: quoted fields with embedded newlines
      header_rows: 1       # excel: header row
      row_tag: <entity>   # xml: repeating row element

- Excel drops read the FIRST sheet by default (no sheet_name in these configs).
- JSON multiline (array vs JSONL vs pretty object) is AUTO-DETECTED by the
  framework from the file head - no `multiline` key.
- XML without a matching row_tag falls back to the root element's first child.

Contract: 1 YAML -> 1 bronze, 1 silver, 1 quarantine table per source, across
csv / xlsx / xls / json / jsonl / ndjson / xml / parquet drops.

NOTE: this folder is NOT part of the bundle deploy (databricks.yml includes
only resources/*.yml). Sync is manual: edit here, copy to the config volume,
and the MDD Config Loader job MERGEs it into pipeline_configs.
