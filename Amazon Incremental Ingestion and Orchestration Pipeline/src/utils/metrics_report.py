import json
from pathlib import Path

import duckdb
import yaml


def main() -> None:
    with open("configs/pipeline.yaml", "r", encoding="utf-8") as f:
        cfg = yaml.safe_load(f)

    con = duckdb.connect(cfg["paths"]["metadata_db"])
    latest = con.execute(
        """
        SELECT run_id, status, input_rows, incremental_rows, clean_rows, fact_rows, quality_passed, duration_seconds
        FROM pipeline_runs
        ORDER BY run_id DESC
        LIMIT 1
        """
    ).fetchone()
    if latest is None:
        con.close()
        report = {
            "project": "amazon",
            "message": "No pipeline_runs found. Execute make pipeline first.",
        }
        out_path = Path("logs/metrics_report.json")
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
        print(str(out_path))
        return

    quality_summary = con.execute(
        """
        SELECT check_name, severity, status, failed_count, message
        FROM quality_results
        WHERE run_id = ?
        ORDER BY check_name
        """,
        [latest[0]],
    ).fetchall()
    con.close()

    report = {
        "project": "amazon",
        "latest_run": {
            "run_id": latest[0],
            "status": latest[1],
            "input_rows": latest[2],
            "incremental_rows": latest[3],
            "clean_rows": latest[4],
            "fact_rows": latest[5],
            "quality_passed": latest[6],
            "duration_seconds": latest[7],
        },
        "quality_checks": [
            {
                "check_name": row[0],
                "severity": row[1],
                "status": row[2],
                "failed_count": row[3],
                "message": row[4],
            }
            for row in quality_summary
        ],
    }

    out_path = Path("logs/metrics_report.json")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print(str(out_path))


if __name__ == "__main__":
    main()
