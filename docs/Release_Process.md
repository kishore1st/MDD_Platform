# MDD Platform - Release Process

Versions are SemVer tags (`vMAJOR.MINOR.PATCH`). MAJOR: breaking config contract
(new `config_version`); MINOR: new capability (source types, gold options, ops views);
PATCH: fixes with no contract change.

## Cutting a release
1. **Prechecks** (all must pass before tagging):
   - `pytest tests` green locally (33 tests as of v0.3.0).
   - `databricks bundle validate --strict` green.
   - Orchestration regression run (run-now with `catalog_name` + `schema_map`) SUCCESS.
2. **Update files**: bump `VERSION`, add the new version's section to `CHANGELOG.md`
   (grouped Added/Fixed, with commit hashes), update
   `docs/IP_Readiness_and_Gap_Register.md` if gaps opened or closed.
3. **Commit + push to main** - triggers `.github/workflows/ci.yml`; the pytest job
   must go green on GitHub before tagging.
4. **Tag**: `git tag vX.Y.Z && git push origin vX.Y.Z` - the tag push triggers
   `.github/workflows/release.yml`, which extracts the tag's CHANGELOG section and
   publishes a GitHub Release with it (GITHUB_TOKEN, `contents: write`).
5. **Verify**: both workflow runs green on the GitHub Actions page; the Release
   appears under Releases with the CHANGELOG notes.
6. **Client rollout**: installed clients follow `docs/Upgrade_Runbook.md`; new
   installs follow the greenfield Target Setup flow.

## Rollback
- Redeploy the previous bundle deployment (`databricks bundle deploy` keeps
  deployment history; jobs/notebooks revert on redeploy).
- Restore client config YAMLs from the config volume backup; `config_version` guards
  against an older loader misreading newer configs.
- Gold tables are derived and rebuildable from bronze/silver - worst case, drop and
  rebuild from the config.
