---
name: mdd-greenfield-deploy
description: Stand up the MDD metadata-driven lakehouse platform in a greenfield (new client) workspace from the reusable deployment bundle, and onboard CSV, XLSX, JSON, XML, and database-CDC sources. Read when deploying the MDD platform to a new workspace, running target setup or smoke test, or onboarding non-CSV file formats or database sources.
---

# MDD Greenfield Deployment & Source-Format Extension

Two jobs: (1) turn a brand-new client workspace into a fully operating MDD platform in ~45–60 minutes with one deploy-time variable; (2) onboard sources in CSV, XLSX, JSON, XML, or database CDC (`source_type: database` — shipped).

Companion skill: `mdd-lakehouse-framework` — in-place platform operation (YAML reference, runbooks, schema evolution, DQ, PII, ops views). Read THIS one for greenfield deployments and new file formats.

## What ships in the bundle

- Declarative Automation Bundle: `databricks.yml` + `resources/jobs.yml` (10 jobs) + `resources/alerts.yml` (4 alerts, deployed paused) + 8-page Ops Dashboard + 15 notebooks + reference YAML config + landing samples + captured ops-view DDLs (23+ views, incl. v_header_mismatches header-rejection forensics and v_gold_lineage silver→gold lineage checks) / metric-view YAMLs (3).
- Fully parameterized: every notebook reads a `catalog_name` widget; every job task passes `${var.catalog_name}`. Nothing client-specific is hardcoded — no post-deploy patching.
- Target Setup regenerates the 6 source-driven ops views from the client's OWN active configs (never from stale captured DDL), so views always exist and match the client's sources.
- The orchestration job runs a config-sync (loader) task before every framework run — new YAMLs dropped into the config volume are picked up automatically on the next run.

## Deployment at a glance

1. `databricks auth login --host https://<TARGET-WORKSPACE-URL>`
2. `databricks bundle validate --strict -t prod`
3. `databricks bundle deploy -t prod --var="catalog_name=<client_catalog>"` (newer bundles then auto-run the config loader as a deploy step)
4. `databricks bundle run mdd_config_loader -t prod` (~2 min; MERGEs YAMLs into the control table so promoted contract changes apply at deploy time — README Step 3.5)
5. `databricks bundle run mdd_target_setup -t prod` (idempotent bootstrap: catalog, schemas, volumes, reference YAML, one framework pass, all views, dashboard patch)
6. Only if the workspace was used before: run `MDD Target Cleanup (mode)` with `mode=full` + `confirm=true`, then re-run setup
7. `databricks bundle run mdd_target_smoke_test -t prod` — all 13 checks must print PASS
8. Go live: unpause the 4 alerts (optionally add the header-mismatch rejection alert)
9. Onboard datasets: drop the YAML into `/Volumes/<catalog>/config/config_files/` and files into `/Volumes/<catalog>/landing/source_files/<source>/` — the next orchestration run ingests them

Full runbook (prerequisites, GitHub Actions zero-laptop path, timing, troubleshooting): [references/greenfield-deployment.md](references/greenfield-deployment.md)

## Source formats

| Format | Mechanism | Notes |
|---|---|---|
| CSV | `format: csv`, `delimiter: 'auto'` | native — header-contract verified pre-parse (≥ min_header_match_pct, default 75%) |
| JSON | `format: json`, `multiLine: 'true'` for array-wrapped files | native — Auto Loader reads it directly |
| XLSX | `header_rows: <n>` option in the YAML | native for standard sheets; converter only for exotic layouts |
| XML | `row_tag: <element>` option in the YAML | native for row-oriented XML; converter for deeply nested docs |
| Databases | `source_type: database` + Lakeflow Connect CDC pipeline → `bronze.<source>` | shipped — connector owns bronze; silver defers until the CDC table exists; see databases reference |

One universal YAML per source accepts **mixed-format** landing folders (CSV+JSON+Parquet proven E2E) — everything lands in one bronze/silver/quarantine set.

**Onboarding a database source:** create the UC connection + Lakeflow Connect CDC pipeline targeting `<catalog>.bronze.<source>`, drop its YAML (`source_type: database`, `bronze.watermark_column`) — silver builds automatically once the first change rows land.

YAML snippets, format details, and invariants: [references/file-formats.md](references/file-formats.md) — database extension patterns: [references/databases-roadmap.md](references/databases-roadmap.md)

## Attaching this skill to a greenfield workspace

- Per-user: copy this skill folder into the client user's `/Workspace/Users/<user>/.assistant/skills/mdd-greenfield-deploy/`.
- Workspace-wide (all users in the client workspace): place at `/Workspace/.assistant/skills/mdd-greenfield-deploy/`.
- The files are plain markdown — no installation or registration step. Verify with: the assistant lists the skill in its user-skill registry.

## Rules of engagement

- Never hardcode client catalogs or job IDs — resolve jobs by NAME; catalog always comes from the `catalog_name` parameter.
- The landing-folder contract is sacred: the framework only ever sees files in a source's landing folder. Anything an upstream converter (xlsx/xml/database export) writes there flows through the standard YAML machinery — DQ rules, PII masking, SCD1/SCD2, quarantine, ops views all apply unchanged.
- Never declare a greenfield deploy done without the smoke test printing PASS on all 13 checks.
- Re-deploys overwrite dashboard patches — always re-run `mdd_target_setup` after any redeploy (it is idempotent).