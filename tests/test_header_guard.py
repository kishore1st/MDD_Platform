"""Unit tests for the EXACT header-guard math used by bronze ingestion.

header_contract_match is extracted verbatim from the deployed framework source
(conftest.py) - these tests protect the [HEADER_MISMATCH] pre-parse rejection
contract: position-independent, case-insensitive SET matching, distinct-token
percentage over the contract columns.
"""

WANT = ["txn_id", "dept_id", "amount"]


def test_exact_match_is_100(fw_ns):
    pct, matched, toks = fw_ns["header_contract_match"]("txn_id,dept_id,amount", ",", WANT)
    assert pct == 100.0 and matched == WANT and toks == ["txn_id", "dept_id", "amount"]


def test_case_insensitive(fw_ns):
    pct, _, _ = fw_ns["header_contract_match"]("TXN_ID,Dept_ID,AMOUNT", ",", WANT)
    assert pct == 100.0


def test_shuffled_header_is_100(fw_ns):
    pct, _, _ = fw_ns["header_contract_match"]("amount, txn_id, dept_id", ",", WANT)
    assert pct == 100.0


def test_quoted_tokens_stripped(fw_ns):
    pct, _, toks = fw_ns["header_contract_match"]("\x22txn_id\x22,\x27dept_id\x27,amount", ",", WANT)
    assert pct == 100.0 and toks == ["txn_id", "dept_id", "amount"]


def test_partial_match_math(fw_ns):
    pct, matched, _ = fw_ns["header_contract_match"]("txn_id,whatever", ",", WANT)
    assert abs(pct - 100.0 / 3) < 1e-9 and matched == ["txn_id"]


def test_duplicate_tokens_counted_once(fw_ns):
    pct, _, _ = fw_ns["header_contract_match"]("txn_id,txn_id", ",", WANT)
    assert abs(pct - 100.0 / 3) < 1e-9


def test_wrong_feed_is_zero(fw_ns):
    pct, matched, _ = fw_ns["header_contract_match"]("invoice_no,vendor,total", ",", WANT)
    assert pct == 0.0 and matched == []


def test_extra_headers_ignored(fw_ns):
    pct, _, _ = fw_ns["header_contract_match"]("txn_id,dept_id,amount,extra_col", ",", WANT)
    assert pct == 100.0


def test_empty_header_no_tokens(fw_ns):
    # headerless file: pct computes 0 but the GUARD skips rejection when there are no tokens
    pct, matched, toks = fw_ns["header_contract_match"]("", ",", WANT)
    assert pct == 0.0 and matched == [] and toks == []


def test_empty_contract_is_100(fw_ns):
    pct, _, _ = fw_ns["header_contract_match"]("anything,goes", ",", [])
    assert pct == 100.0


def test_tab_delimiter(fw_ns):
    pct, _, _ = fw_ns["header_contract_match"]("txn_id\tdept_id\tamount", "\t", WANT)
    assert pct == 100.0


def test_threshold_boundary_semantics(fw_ns):
    # 2 of 3 matched = 66.7% < default 75% threshold -> the file would be rejected
    pct, _, _ = fw_ns["header_contract_match"]("txn_id,dept_id,unrelated", ",", WANT)
    assert pct < 75.0
