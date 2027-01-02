"""Fixture E2E: every REAL config in the repo must pass the REAL validators.

No Spark, no workspace: this is the deploy-time config contract gate - the same
validation the Config Loader enforces on a live load, run in CI against the repo
YAMLs (source_configs/*.yaml and source_configs/gold/*.yaml).
"""
import yaml


def test_source_yaml_contract(loader_ns, source_yaml_paths):
    assert source_yaml_paths, "no source YAMLs found in source_configs/"
    for p in source_yaml_paths:
        cfg = yaml.safe_load(p.read_text(encoding="utf-8"))
        assert cfg.get("source_name"), f"{p}: missing source_name"
        names = [c["name"] for c in cfg["columns"]]
        assert names and all(n.replace("_", "").isalnum() for n in names), p
        keys = cfg.get("business_keys") or []
        assert keys and set(keys) <= set(names), f"{p}: business_keys must be a non-empty subset of columns"
        for r in cfg.get("quality_rules") or []:
            assert r.get("column") in names, f"{p}: quality rule references unknown column {r}"
        for col in (cfg.get("pii_columns") or {}):
            assert col in names, f"{p}: pii_columns references unknown column {col}"
        assert (cfg.get("processing") or "batch") in ("batch", "streaming"), f"{p}: bad processing tier"
        if cfg.get("config_version") is not None:
            assert str(cfg["config_version"]) == "1", f"{p}: unsupported config_version"
        # AI-readiness description requirement is GOLD-only; source YAMLs may carry
        # comment: instead. Gold YAMLs get the strict check in test_gold_yaml_contract.
        s = cfg.get("silver") or {}
        mk = s.get("merge_keys") or s.get("business_keys") or keys
        assert mk and set(mk) <= set(names), f"{p}: silver merge keys must be a subset of columns"
        loader_ns["validate_transformations"](cfg)  # REAL validator over the REAL config


def test_gold_yaml_contract(loader_ns, gold_yaml_paths):
    assert gold_yaml_paths, "no gold YAMLs found in source_configs/gold/"
    for p in gold_yaml_paths:
        cfg = yaml.safe_load(p.read_text(encoding="utf-8"))
        assert cfg.get("description"), f"{p}: entity description required (table COMMENT)"
        loader_ns["validate_gold_entity"](cfg)  # REAL validator over the REAL config
