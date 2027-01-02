"""Shared pytest harness for the MDD platform.

The validators live inside the notebook sources (MDD Config Loader / MDD
Metadata-Driven Pipeline Framework .py files). This harness AST-extracts the
pure functions and module constants WITHOUT executing any notebook top-level
code (no Spark, no dbutils, no workspace) so CI unit-tests the exact
production logic, not a copy of it.
"""
import ast
import json
import pathlib
import re

import pytest

REPO = pathlib.Path(__file__).resolve().parents[1]
LOADER_NB = REPO / "MDD Config Loader.py"
FRAMEWORK_NB = REPO / "MDD Metadata-Driven Pipeline Framework.py"


def _read_nb_source(path: pathlib.Path) -> str:
    """Notebook source -> plain python (drops # MAGIC / # DBTITLE export lines)."""
    lines = []
    for line in path.read_text(encoding="utf-8").splitlines():
        if line.startswith("# MAGIC") or line.startswith("# DBTITLE"):
            continue
        lines.append(line)
    return "\n".join(lines)


def _extract(src: str, funcs, assigns):
    """AST-extract TOP-LEVEL functions/assigns into a namespace; never exec the module body."""
    ns = {"re": re, "_re": re, "json": json}
    tree = ast.parse(src)
    found = set()
    for node in ast.walk(tree):
        if getattr(node, "col_offset", 0) != 0:
            continue
        if isinstance(node, ast.FunctionDef) and node.name in funcs:
            exec(compile(ast.get_source_segment(src, node), f"<extracted:{node.name}>", "exec"), ns)
            found.add(node.name)
        elif isinstance(node, ast.Assign):
            for t in node.targets:
                if isinstance(t, ast.Name) and t.id in assigns:
                    exec(compile(ast.get_source_segment(src, node), f"<extracted:{t.id}>", "exec"), ns)
                    found.add(t.id)
    missing = (set(funcs) | set(assigns)) - found
    assert not missing, f"extraction failed, not found at module level: {sorted(missing)}"
    return ns


@pytest.fixture(scope="session")
def loader_ns():
    """REAL validators from the Config Loader (validate_transformations, validate_gold_entity)."""
    return _extract(_read_nb_source(LOADER_NB),
                    funcs={"validate_transformations", "validate_gold_entity", "_bad"},
                    assigns={"TFN_ALLOW", "TFN_KEYWORDS", "GOLD_AGG", "_NAME_RE",
                             "_TWO_PART_RE", "MASK_FN"})


@pytest.fixture(scope="session")
def fw_ns():
    """REAL pure header-guard matcher from the Framework (header_contract_match)."""
    return _extract(_read_nb_source(FRAMEWORK_NB),
                    funcs={"header_contract_match"}, assigns=set())


@pytest.fixture(scope="session")
def source_yaml_paths():
    return sorted((REPO / "source_configs").glob("*.yaml"))


@pytest.fixture(scope="session")
def gold_yaml_paths():
    return sorted((REPO / "source_configs" / "gold").glob("*.yaml"))
