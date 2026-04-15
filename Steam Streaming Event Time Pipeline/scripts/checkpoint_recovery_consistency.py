import argparse
import hashlib
import json
from pathlib import Path

import duckdb


def _build_signature(output_glob: str) -> str:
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
    payload = json.dumps(rows, ensure_ascii=False)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--output-glob", default="data/gold/stream_metrics/*.parquet")
    parser.add_argument("--baseline-file", default="logs/checkpoint_baseline.json")
    parser.add_argument("--mode", choices=["save", "compare"], required=True)
    args = parser.parse_args()

    Path("logs").mkdir(parents=True, exist_ok=True)
    current_signature = _build_signature(args.output_glob)

    if args.mode == "save":
        Path(args.baseline_file).write_text(
            json.dumps({"signature": current_signature}, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        print(f"Baseline saved: {args.baseline_file}")
        return

    baseline_path = Path(args.baseline_file)
    if not baseline_path.exists():
        raise FileNotFoundError(f"Baseline file not found: {args.baseline_file}")
    baseline = json.loads(baseline_path.read_text(encoding="utf-8"))
    if baseline["signature"] != current_signature:
        raise AssertionError("Aggregation mismatch after checkpoint recovery.")
    print("Checkpoint recovery consistency verified.")


if __name__ == "__main__":
    main()
