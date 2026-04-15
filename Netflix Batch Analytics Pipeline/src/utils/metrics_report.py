import json
from pathlib import Path

import duckdb
import yaml


def main() -> None:
    with open("configs/pipeline.yaml", "r", encoding="utf-8") as f:
        cfg = yaml.safe_load(f)

    duckdb_path = cfg["paths"]["duckdb_path"]
    out_path = Path("logs/metrics_report.json")
    out_path.parent.mkdir(parents=True, exist_ok=True)

    con = duckdb.connect(duckdb_path)
    latest = con.execute(
        """
        SELECT run_id, status, ratings_raw, ratings_clean, duplicate_removed, duration_seconds
        FROM pipeline_runs
        ORDER BY run_id DESC
        LIMIT 1
        """
    ).fetchone()
    if latest is None:
        con.close()
        metrics = {
            "project": "netflix",
            "message": "No pipeline_runs found. Execute make run first.",
        }
        out_path.write_text(json.dumps(metrics, ensure_ascii=False, indent=2), encoding="utf-8")
        print(str(out_path))
        return

    top_movies_count = con.execute("SELECT COUNT(*) FROM top_movies").fetchone()[0]
    user_activity_count = con.execute("SELECT COUNT(*) FROM user_activity").fetchone()[0]
    con.close()

    metrics = {
        "project": "netflix",
        "latest_run": {
            "run_id": latest[0],
            "status": latest[1],
            "ratings_raw": latest[2],
            "ratings_clean": latest[3],
            "duplicate_removed": latest[4],
            "duration_seconds": latest[5],
        },
        "gold_tables": {
            "top_movies_rows": top_movies_count,
            "user_activity_rows": user_activity_count,
        },
    }
    out_path.write_text(json.dumps(metrics, ensure_ascii=False, indent=2), encoding="utf-8")
    print(str(out_path))


if __name__ == "__main__":
    main()
