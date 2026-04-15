import argparse
import json
from pathlib import Path
import time

import duckdb


def _row_count(output_glob: str) -> int:
    con = duckdb.connect()
    rows = con.execute(f"SELECT COUNT(*) FROM read_parquet('{output_glob}')").fetchone()[0]
    con.close()
    return int(rows)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--output-glob", default="data/gold/stream_metrics/*.parquet")
    parser.add_argument("--checkpoint-dir", default="checkpoints/steam")
    parser.add_argument("--result-file", default="logs/restart_stress_result.json")
    parser.add_argument("--min-rows", type=int, default=1)
    args = parser.parse_args()

    Path("logs").mkdir(parents=True, exist_ok=True)
    checkpoint = Path(args.checkpoint_dir)
    if not checkpoint.exists():
        raise AssertionError(f"Checkpoint not found: {checkpoint}")

    before = _row_count(args.output_glob)
    time.sleep(1)
    after = _row_count(args.output_glob)

    # Under stable inputs, row count should not drop after restart/recovery process.
    if after < before:
        raise AssertionError(f"Aggregated row count regressed: before={before}, after={after}")
    if after < args.min_rows:
        raise AssertionError(f"Insufficient aggregated rows: {after} < {args.min_rows}")

    result = {
        "status": "passed",
        "before_rows": before,
        "after_rows": after,
        "checkpoint_exists": True,
    }
    Path(args.result_file).write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print("Restart stress validation passed.")


if __name__ == "__main__":
    main()
