from pipeline.quality import load_rule_specs, rule_status


def test_nothing_rejected_passes():
    assert rule_status(0, 1000, "error", 0) == "pass"


def test_any_rejected_row_fails_a_strict_error_rule():
    assert rule_status(1, 1000, "error", 0) == "fail"


def test_warn_rule_never_fails_the_gate():
    assert rule_status(500, 1000, "warn", 0) == "warn"


def test_error_rule_within_allowed_percentage_only_warns():
    assert rule_status(1, 1000, "error", 0.5) == "warn"   # 0.1% rejected, 0.5% allowed


def test_error_rule_over_allowed_percentage_fails():
    assert rule_status(10, 1000, "error", 0.5) == "fail"  # 1.0% rejected, 0.5% allowed


def test_rejected_rows_in_an_empty_table_fail():
    assert rule_status(1, 0, "error", 0) == "fail"


def test_rule_specs_read_defaults_and_table_placeholder(tmp_path):
    config = tmp_path / "demo.yaml"
    config.write_text(
        "table:\n  name: demo_table\n"
        "quality_rules:\n"
        "  - name: strict\n    sql: SELECT * FROM {table} WHERE x < 0\n"
        "  - name: lenient\n    sql: SELECT * FROM {table} WHERE y IS NULL\n"
        "    severity: warn\n    max_rejected_pct: 2\n"
    )
    strict, lenient = load_rule_specs(config)
    assert strict["sql"] == "SELECT * FROM pg.demo_table WHERE x < 0"
    assert strict["severity"] == "error" and strict["max_rejected_pct"] == 0.0
    assert lenient["severity"] == "warn" and lenient["max_rejected_pct"] == 2.0