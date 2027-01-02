# MDD Platform — IP Readiness & Gap Register

_Last updated: 2027-01-02 · lives in the repo next to the agent skills · update on every release._

## Verdict
**Accelerator-grade today; product/IP-grade after the Open gaps below are closed.** The platform's
defensibility is the metadata-driven one-YAML lifecycle end to end — ingestion, DQ, PII governance,
SCD, gold marts, metric views, ops observability, greenfield parameterization — which is genuinely
codified process knowledge, not plumbing.

## What is already defensible (SHIPPED)
- One-YAML source onboarding: universal multi-format dispatch (CSV/Excel/JSON/XML/Parquet), delimiter `auto`, header-contract pre-parse guard (`min_header_match_pct`), name-aligned reads, rescue columns.
- DQ with quarantine attribution; PII mask/tag governance with deferred catch-up; transformation whitelist (config stays metadata, never arbitrary SQL).
- SCD1/SCD2/snapshot merges + typed transformations + native `BACKFILL_TRANSFORMS` backfill.
- Schema-evolution runbooks (REVIEW/ADD/ADD_RULES/ALTER_WIDEN/RENAME/DROP→rebuild) with drift diff.
- Config-driven gold: N-source joins, inherent column selection, incremental affected-keys recompute, auto drop-and-rebuild cold-start, generated metric views, UC lineage checks (`v_gold_lineage`).
- Database sources via Lakeflow Connect CDC into the one-bronze standard (`source_type: database`).
- Full deployment parameterization: `catalog_name` + `schema_map` (JSON overrides) everywhere — code, Target Setup substitution, bundle vars, 24 job task sites.
- Ops layer: 23+ views, dashboard (44 datasets), alerts, `audit.source_registry` master inventory, watermarks, run_log forensics.
- Declarative Automation Bundle greenfield deploy with Target Setup / Smoke Test / Cleanup utilities.
- **Config contract versioning** (`config_version: 1` — loader rejects unknown future versions) and **declared latency tiers** (`processing: batch|streaming`, recorded in `audit.source_registry`).

## Open gaps (ranked)
| # | Gap | Why it blocks IP | Suggested fill |
|---|-----|------------------|----------------|
| 1 | **Automated test suite / CI — SKELETON SHIPPED 2027-01-02** (33 pytest tests green: validator + header-guard + config-contract E2E over all repo YAMLs; GitHub Actions workflow in `.github/workflows/ci.yml`) | Remaining: ingestion-path tests on real Spark, dev-catalog E2E run inside CI, coverage growth | Grow suite: silver/gold merge tests, quarantine attribution, CI-run dev-catalog smoke (secrets-gated `bundle-validate` job already scaffolded) |
| 2 | **Release packaging — SHIPPED 2027-01-02** (VERSION, CHANGELOG.md, docs/Release_Process.md, docs/Upgrade_Runbook.md, tag-triggered GitHub Release via `.github/workflows/release.yml`) | Remaining: a second real release cut through the process to prove it repeats; changelog discipline on every merged change | Keep every PR/commit updating CHANGELOG.md; cut vX releases per docs/Release_Process.md |
| 3 | **Validation matrix** | Only proven on this workspace/catalog | Soak test: multi-catalog, multi-cloud (AWS/Azure/GCP), Free-Edition concurrency limits |
| 4 | **HA / concurrency** | ~1-concurrent-run limitation; queueing is FIFO single slot | Document + optionally fan out per-source jobs or move latency-critical sources to the SDP streaming tier |
| 5 | **Security depth** | PII masking/tags yes; no row-level security or column ACL story | Add RLS/column-mask patterns as config options; secrets/connection automation for DB onboarding |
| 6 | **Legal wrapper** | LICENSE exists; no product terms | License decision (source-available vs proprietary), trademark/name, contributor policy |
| 7 | **Streaming tier execution** | `processing: streaming` is declarative; no SDP AUTO CDC pipeline yet | Build the SDP pipeline that consumes streaming-declared sources (design agreed: continuous Auto Loader → AUTO CDC silver; gold micro-batch/MV) |

## Recently closed
- 2027-01-02: release packaging shipped (gap #2): VERSION + CHANGELOG.md (v0.3.0/v0.2.0/v0.1.0), docs/Release_Process.md, docs/Upgrade_Runbook.md, tag-triggered GitHub Release workflow; first tagged release v0.3.0.
- 2027-01-02: pytest + GitHub Actions skeleton shipped (gap #1, skeleton): 33 tests green — AST-extracted REAL validators (`validate_transformations`, `validate_gold_entity`), pure header-guard matcher (`header_contract_match`, extracted from `ingest_bronze_auto`), and a fixture E2E validating every repo YAML through the real validators; `.github/workflows/ci.yml` added.
- 2027-01-02: schema-name parameterization (`schema_map`) shipped end to end (commit 542b2db).
- 2027-01-02: `config_version` + `processing` keys shipped (loader validation + `audit.source_registry.processing`).
- 2026-12-31: gold schema-rebuild cold-start fix; `v_gold_lineage` shipped.
