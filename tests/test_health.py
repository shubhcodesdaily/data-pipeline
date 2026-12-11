from datetime import date

from pipeline.health import age_label, freshness_status, success_rate


def test_success_rate():
    assert success_rate([]) is None
    assert success_rate(["success", "failed"]) == 50.0
    assert success_rate(["success"] * 3) == 100.0


def test_freshness_status():
    today = date(2026, 12, 11)
    assert freshness_status(date(2026, 10, 1), today, 120) == ("fresh", 71)
    assert freshness_status(date(2026, 4, 1), today, 120)[0] == "STALE"
    assert freshness_status(None, today, 120) == ("no data", None)


def test_freshness_boundary():
    today = date(2026, 12, 11)
    assert freshness_status(date(2026, 8, 13), today, 120)[0] == "fresh"   # exactly 120 days
    assert freshness_status(date(2026, 8, 12), today, 120)[0] == "STALE"   # 121 days


def test_age_label():
    assert age_label(None) == "never"
    assert age_label(300) == "5 min ago"
    assert age_label(7200) == "2 h ago"
    assert age_label(172800) == "2 days ago"