# MDD Platform - Upgrade Runbook (installed client)

In-place upgrade of an existing MDD Platform install to a new release. Greenfield
installs use Target Setup instead (see the `mdd-greenfield-deploy` skill).

## Steps
1. **Pull the release tag** and run the local gates:
   `pytest tests` (33 tests) and `databricks bundle validate --strict --target prod`.
2. **Check `config_version`** in the release notes vs the client's YAMLs - a MAJOR
   bump means a config migration step first (see the release's CHANGELOG section).
3. **Deploy the bundle**: `databricks bundle deploy --target prod`
   (updates notebooks + jobs; bundle vars `catalog_name` / `schema_map` stay in the
   client's deployment).
4. **Run the Config Loader job** - validates every YAML through the new validators
   and applies additive registry ALTERs (e.g. `source_registry.processing` in
   v0.3.0). A failed validation stops here, before any pipeline run.
5. **Orchestration regression run**: run-now the Orchestration job with the client's
   `catalog_name` + `schema_map`; verify `audit.run_log` shows SUCCESS rows for
   bronze/silver/gold (gold-only rows are normal on idle sources) and gold
   watermarks advance.
6. **Semantic smoke**: the `semantic_smoke` task regenerates and verifies the metric
   views - confirm no new FAILED rows in `audit.sm_registry`.

## Rollback
- Redeploy the previous bundle deployment; run the Config Loader once to restore the
  registry shape, then a normal orchestration run.
- Config YAMLs: restore from the config volume backup (`/Volumes/<cat>/<schema>/.../config_files`).
- Gold marts are derived: rebuild from bronze/silver if a rebuild is ever needed.
