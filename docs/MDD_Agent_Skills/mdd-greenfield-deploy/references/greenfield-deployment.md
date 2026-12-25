# Greenfield Deployment Runbook (new client workspace)

Ground truth: the bundle repo's README.md. This file mirrors the as-built runbook.

## Prerequisites

- Laptop with Databricks CLI v0.281+ (pip install databricks-sdk / brew).
- Target workspace: deploying user with **CREATE CATALOG** rights and a SQL warehouse (default expected name `Serverless Starter Warehouse`; override with `warehouse_name`).
- Git access to the bundle repository.

## Steps (total ~45-60 min)

**Step 1 - Get the bundle.** `git clone <bundle-repo-url>` then `cd MDD_Platform`. The repo is the canonical package: 15 notebook `.py` sources, `databricks.yml`, `resources/`, reference YAML config, captured assets, metric-view YAMLs.

**Step 2 - Authenticate.** `databricks auth login --host https://<TARGET-WORKSPACE-URL>`

**Step 3 - Validate + deploy (~5 min).**

- `databricks bundle validate --strict -t prod`
- `databricks bundle deploy -t prod --var catalog_name=<client_catalog>`

Deploys 10 jobs, 15 notebooks, the 8-page Ops Dashboard, 4 alerts (paused), and bundle assets to `/Workspace/MDD_DataPlatform` - all bound to the client catalog from the first run (every job task passes `catalog_name`; nothing needs post-deploy patching).

**Step 3.5 - Sync pipeline configs (~2 min).** `databricks bundle run mdd_config_loader -t prod`

- MERGEs the bundle's YAML configs into the control table right after deploy (idempotent), so promoted contract changes (new columns, thresholds, exception rules such as `min_header_match_pct`) take effect immediately instead of at the next hourly orchestration run or file-arrival trigger.
- Newer bundles run this automatically as a deploy step in `databricks.yml`; run the command manually to verify or to sync without a full deploy.
- Gate UAT promotions with the Schema Evolution Runbook in REVIEW mode (expect "no drift").

**Step 4 - Bootstrap (~15 min).** `databricks bundle run mdd_target_setup -t prod`

- Creates catalog + schemas (audit, bronze, config, landing, quarantine, silver, ops) + volumes (config_files, checkpoints, source_files) - all IF NOT EXISTS, idempotent.
- Loads the reference YAML config(s) with the client catalog substituted into each YAML.
- Runs config loader + one framework pass so all tables are created (empty).
- Applies generic captured ops views + 3 metric views (job IDs + catalog substituted); regenerates the 6 source-driven views via the builders from the client's own sources.
- Patches the Ops Dashboard with the client's orchestration job ID.

**Step 5 - (only if the workspace was used before) cleanup (~2 min).** Run `MDD Target Cleanup (mode)` from the Jobs UI with `mode=full` + `confirm=true` for a fresh start (`soft` keeps configs/audit; `dry` only prints the plan). Then re-run setup.

**Step 6 - Smoke test (~10 min).** `databricks bundle run mdd_target_smoke_test -t prod`. Uploads sample landing files, runs one pipeline pass, re-runs the ops-view builders, and verifies 13 checks (run_log all-success, silver rows > 0, PII masks live, ops + metric views queryable, dashboard dataset SQL executes). All must print PASS.

**Step 7 - Go live (~5 min).** Unpause the 4 MDD alerts; open the Ops Dashboard (first File Lifecycle render takes 1-2 min - it scans the landing volume). Hourly orchestration, 02:00 UTC maintenance, 03:00 UTC ops-view refresh deploy UNPAUSED and start immediately. Optionally add the header-mismatch rejection alert (hourly; condition: `audit.header_mismatches` rejections in the last 24h >= 1) - the reference deployment runs it alongside the 4 bundle alerts; note its 24h window keeps re-alerting hourly until rejections age out (a 1h window is the low-noise alternative).

**Step 8 - Onboard the client's datasets.** Author a YAML per source, drop it into `/Volumes/<catalog>/config/config_files/`, drop the files into `/Volumes/<catalog>/landing/source_files/<source>/`. The next orchestration run auto-loads the config (config-sync task) and ingests the files. Zero code changes, forever.

## Zero-laptop alternative (GitHub Actions)

Workflow `deploy-client` (`deploy.yml`): pick the client's pre-configured GitHub environment (holds DATABRICKS_HOST, DATABRICKS_CLIENT_ID, DATABRICKS_CLIENT_SECRET), input `catalog_name` (+ `warehouse_name`), tick `run_setup_and_smoke` - deploy, setup, and smoke test execute end-to-end (~25 min) from the GitHub UI.

Canary pattern: deploy the same bundle to `<client>_staging` first (its own `catalog_name` value), smoke test, then deploy to the production catalog.

## Timing summary

| Step | Time |
|---|---|
| Clone + auth + validate + deploy | 10 min |
| Setup | 15 min |
| (Optional) cleanup | 2 min |
| Smoke test | 10 min |
| Go-live config | 5 min |
| Total | 45-60 min |

## Troubleshooting

- `bundle validate` fails on `warehouse_id` - upgrade to CLI v0.281+, or hardcode the warehouse lookup in `databricks.yml`.
- CREATE CATALOG permission error - have the workspace admin run setup or grant metastore rights.
- Setup reports DEFERRED views - normal for a few data-dependent views; the smoke test retries them AND re-runs the builders after sample data lands.
- Dashboard pages empty right after deploy - nightly view refresh + ~1-day billing telemetry lag in a new workspace (expected).
- After any re-deploy - re-run `mdd_target_setup` (idempotent) to re-apply dashboard patches.
