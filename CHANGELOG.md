# Changelog

All notable changes to the MDD Platform. Format: Keep a Changelog; versions: SemVer
tags (vMAJOR.MINOR.PATCH) pushed to the repo - a tag push triggers
`.github/workflows/release.yml`, which publishes a GitHub Release from the matching
section below.

## v0.3.0 - 2027-01-02
### Added
- CI test skeleton (IP gap #1): 33 pytest tests exercising the REAL config validators
  (silver transformations, gold entities), the header-contract guard (pure
  `header_contract_match` extracted from `ingest_bronze_auto`, behavior identical),
  and a fixture E2E validating every repo YAML through the real validators (`tests/`).
  GitHub Actions workflow `.github/workflows/ci.yml`: pytest job + secrets-gated
  `databricks bundle validate --strict` job. (d580ed2)
- Config contract versioning: `config_version: 1` in every source YAML, loader rejects
  unknown versions. Declared latency tiers: `processing: batch|streaming` per source,
  validated by the loader and recorded in `audit.source_registry.processing`. (da59b96)
- Release packaging (this change): VERSION, CHANGELOG.md, docs/Release_Process.md,
  docs/Upgrade_Runbook.md, tag-triggered `.github/workflows/release.yml`.
- IP Readiness & Gap Register (docs/IP_Readiness_and_Gap_Register.md).
### Fixed
- Repo mirror filename for the Config Loader restored (`MDD Config Loader.py`). (557a045)
- CI pinned to Python 3.12 (matches the Databricks runtime the notebooks run
  on; the framework/loader sources use PEP 701 nested-quote f-strings, which fail
  `ast.parse` on 3.11). Release workflow simplified to a `scripts/release_notes.py`
  call (no heredoc in YAML).

## v0.2.0 - 2027-01-02
### Added
- Full deployment parameterization: `catalog_name` + `schema_map` (JSON schema-name
  overrides) across all five core notebooks, Target Setup substitution (views, YAMLs,
  metric views, dashboard, volumes), and the bundle (24 job task sites). (542b2db)
- Database sources via Lakeflow Connect CDC into the one-bronze standard
  (`source_type: files | database`). (ee9fa43)
- `audit.source_registry` master inventory + dashboard source-type breakdown. (06cf7d5)
- Gold lineage checks: ops view `v_gold_lineage` + dashboard Gold lineage panel. (f9457c9)
### Fixed
- Gold schema-rebuild cold-start: derived gold is rebuildable - output schema change
  drops and rebuilds the mart instead of failing the run. (7534db0)

## v0.1.0 - 2026-12-28 to 2026-12-31 (platform core, untagged)
### Added
- Metadata-driven one-YAML framework: universal multi-format ingestion
  (CSV/Excel/JSON/XML/Parquet), delimiter auto-sniff, header-contract pre-parse guard
  (`min_header_match_pct`), name-aligned reads, rescue columns.
- DQ engine with quarantine attribution; PII mask/tag governance with deferred
  catch-up; SCD1/SCD2/snapshot merges; typed transformations + native
  `BACKFILL_TRANSFORMS` backfill; schema-evolution runbooks.
- Config-driven gold layer: N-source joins, inherent column selection, incremental
  affected-key recompute, snapshot history, auto drop-and-rebuild, generated UC metric
  views (`gold.<entity>_metrics`), SCD2 versioning, AI-readiness metadata.
- Ops layer: 23+ views, ops dashboard (44 datasets), alerts, watermarks, run_log
  forensics, semantic-model health; Declarative Automation Bundle greenfield deploy
  with Target Setup / Smoke Test / Cleanup utilities.
