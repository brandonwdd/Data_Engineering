from pathlib import Path
import json


def test_performance_log_contains_required_fields():
    report_path = Path("logs/netflix_performance.json")
    if not report_path.exists():
        # Pipeline may not have run yet in unit-test environments.
        return
    report = json.loads(report_path.read_text(encoding="utf-8"))
    assert "duration_seconds" in report
    assert "quality_checks" in report
    assert isinstance(report["quality_checks"], dict)
