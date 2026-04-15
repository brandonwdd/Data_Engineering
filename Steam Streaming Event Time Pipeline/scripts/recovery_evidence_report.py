import argparse
import hashlib
import json
from pathlib import Path

import duckdb


def _agg_rows(output_glob: str):
    con = duckdb.connect()
    rows = con.execute(
        f"""
        SELECT
            CAST(window_start AS VARCHAR) AS window_start,
            CAST(window_end AS VARCHAR) AS window_end,
            app_id,
            app_name,
            SUM(review_count) AS review_count,
            ROUND(AVG(avg_score), 6) AS avg_score,
            SUM(total_votes) AS total_votes,
            SUM(late_event_count) AS late_event_count
        FROM read_parquet('{output_glob}')
        GROUP BY 1, 2, 3, 4
        ORDER BY 1, 2, 3, 4
        """
    ).fetchall()
    con.close()
    return rows


def _signature(rows) -> str:
    payload = json.dumps(rows, ensure_ascii=False)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--output-glob", default="data/gold/stream_metrics/*.parquet")
    parser.add_argument("--baseline-file", default="logs/checkpoint_baseline.json")
    parser.add_argument("--out-file", default="logs/recovery_evidence_report.json")
    args = parser.parse_args()

    Path("logs").mkdir(parents=True, exist_ok=True)
    baseline_path = Path(args.baseline_file)
    if not baseline_path.exists():
        raise FileNotFoundError("Missing baseline. Run: make checkpoint-baseline")

    baseline = json.loads(baseline_path.read_text(encoding="utf-8"))
    current_rows = _agg_rows(args.output_glob)
    current_signature = _signature(current_rows)

    checkpoint_exists = Path("checkpoints/steam").exists()
    consistent = baseline.get("signature") == current_signature

    report = {
        "checkpoint_exists": checkpoint_exists,
        "baseline_signature": baseline.get("signature"),
        "current_signature": current_signature,
        "aggregation_consistent_after_restart": consistent,
        "aggregated_row_count": len(current_rows),
        "status": "pass" if checkpoint_exists and consistent else "fail",
    }
    Path(args.out_file).write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")

    if report["status"] != "pass":
        raise AssertionError("Recovery evidence check failed.")
    print(args.out_file)


if __name__ == "__main__":
    main()
