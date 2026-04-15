import json
from pathlib import Path

import yaml


def main() -> None:
    cfg = yaml.safe_load(Path("configs/pipeline.yaml").read_text(encoding="utf-8"))
    runtime_limit = float(cfg["performance"]["max_pipeline_runtime_seconds"])
    report_path = Path("logs/netflix_performance.json")
    if not report_path.exists():
        raise FileNotFoundError("Run pipeline first to generate logs/netflix_performance.json")

    report = json.loads(report_path.read_text(encoding="utf-8"))
    runtime = float(report["duration_seconds"])
    quality_checks = report.get("quality_checks", {})
    failed_checks = [name for name, ok in quality_checks.items() if not ok]
    if runtime > runtime_limit:
        raise AssertionError(f"Runtime {runtime}s exceeds limit {runtime_limit}s")
    if failed_checks:
        raise AssertionError(f"Quality checks failed: {failed_checks}")
    print("Netflix performance and quality gate passed.")


if __name__ == "__main__":
    main()
