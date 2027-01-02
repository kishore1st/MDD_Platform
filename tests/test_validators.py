"""Unit tests for the REAL config validators (extracted from the Config Loader)."""

import pytest


def _cfg(**over):
    base = {
        "source_name": "t1",
        "columns": [{"name": "a"}, {"name": "b"}],
        "business_keys": ["a"],
        "silver": {"merge_keys": ["a"]},
    }
    base.update(over)
    return base


def test_valid_transformation_passes(loader_ns):
    cfg = _cfg(silver={"merge_keys": ["a"], "transformations": [
        {"column": "a_norm", "type": "string", "expr": "trim(upper(a))"}]})
    loader_ns["validate_transformations"](cfg)  # must not raise


def test_forbidden_select_rejected(loader_ns):
    cfg = _cfg(silver={"transformations": [{"column": "x", "type": "string", "expr": "select 1"}]})
    with pytest.raises(ValueError):
        loader_ns["validate_transformations"](cfg)


def test_forbidden_semicolon_rejected(loader_ns):
    cfg = _cfg(silver={"transformations": [{"column": "x", "type": "string", "expr": "a;drop"}]})
    with pytest.raises(ValueError):
        loader_ns["validate_transformations"](cfg)


def test_unknown_function_rejected(loader_ns):
    cfg = _cfg(silver={"transformations": [{"column": "x", "type": "int", "expr": "year(a)"}]})
    with pytest.raises(ValueError):
        loader_ns["validate_transformations"](cfg)


def test_unknown_identifier_rejected(loader_ns):
    cfg = _cfg(silver={"transformations": [{"column": "x", "type": "string", "expr": "concat(a, ghost_col)"}]})
    with pytest.raises(ValueError):
        loader_ns["validate_transformations"](cfg)


def test_target_collision_with_existing_column_rejected(loader_ns):
    cfg = _cfg(silver={"transformations": [{"column": "a", "type": "string", "expr": "trim(a)"}]})
    with pytest.raises(ValueError):
        loader_ns["validate_transformations"](cfg)


def test_exclude_unknown_column_rejected(loader_ns):
    cfg = _cfg(silver={"exclude_columns": ["ghost"]})
    with pytest.raises(ValueError):
        loader_ns["validate_transformations"](cfg)


def test_exclude_business_key_rejected(loader_ns):
    cfg = _cfg(silver={"exclude_columns": ["a"]})
    with pytest.raises(ValueError):
        loader_ns["validate_transformations"](cfg)


def test_exclude_transform_target_rejected(loader_ns):
    cfg = _cfg(silver={"exclude_columns": ["a_norm"], "transformations": [
        {"column": "a_norm", "type": "string", "expr": "trim(a)"}]})
    with pytest.raises(ValueError):
        loader_ns["validate_transformations"](cfg)


# --- gold entity validator ---

def _gold(**over):
    base = {
        "entity": "daily_perf",
        "description": "Daily sales performance by department (fixture).",
        "columns": {
            "txn_date": {"description": "Transaction date (grain)."},
            "total_amount": {"description": "Sum of sales amount."},
        },
        "sources": [
            {"table": "silver.sales", "alias": "s"},
            {"table": "silver.employee", "alias": "e", "join": ["s.emp_id = e.employee_id"]},
        ],
        "grain": [{"col": "s.txn_date", "as": "txn_date"}],
        "measures": [{"col": "s.amount", "agg": "sum", "as": "total_amount"}],
    }
    base.update(over)
    return base


def test_gold_valid_entity_passes(loader_ns):
    loader_ns["validate_gold_entity"](_gold())  # must not raise


def test_gold_single_part_table_rejected(loader_ns):
    with pytest.raises(ValueError):
        loader_ns["validate_gold_entity"](_gold(sources=[{"table": "sales", "alias": "s"}]))


def test_gold_duplicate_alias_rejected(loader_ns):
    with pytest.raises(ValueError):
        loader_ns["validate_gold_entity"](_gold(sources=[
            {"table": "silver.sales", "alias": "s"},
            {"table": "silver.employee", "alias": "s"}]))


def test_gold_missing_join_rejected(loader_ns):
    with pytest.raises(ValueError):
        loader_ns["validate_gold_entity"](_gold(sources=[
            {"table": "silver.sales", "alias": "s"},
            {"table": "silver.employee", "alias": "e"}]))


def test_gold_join_unknown_alias_rejected(loader_ns):
    with pytest.raises(ValueError):
        loader_ns["validate_gold_entity"](_gold(sources=[
            {"table": "silver.sales", "alias": "s"},
            {"table": "silver.employee", "alias": "e", "join": ["s.x = q.y"]}]))


def test_gold_forbidden_token_in_join_rejected(loader_ns):
    with pytest.raises(ValueError):
        loader_ns["validate_gold_entity"](_gold(sources=[
            {"table": "silver.sales", "alias": "s"},
            {"table": "silver.employee", "alias": "e", "join": ["s.x = e.y; drop table z"]}]))


def test_gold_unknown_measure_agg_rejected(loader_ns):
    with pytest.raises(ValueError):
        loader_ns["validate_gold_entity"](_gold(
            measures=[{"col": "s.amount", "agg": "median", "as": "m"}]))


def test_gold_unknown_grain_alias_rejected(loader_ns):
    with pytest.raises(ValueError):
        loader_ns["validate_gold_entity"](_gold(grain=[{"col": "q.d", "as": "d"}]))


def test_gold_bad_history_mode_rejected(loader_ns):
    with pytest.raises(ValueError):
        loader_ns["validate_gold_entity"](_gold(history="scd3"))


def test_gold_bad_refresh_mode_rejected(loader_ns):
    with pytest.raises(ValueError):
        loader_ns["validate_gold_entity"](_gold(refresh="streaming"))
