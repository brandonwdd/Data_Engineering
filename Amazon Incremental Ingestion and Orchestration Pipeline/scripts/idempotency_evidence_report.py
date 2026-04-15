import json
from pathlib import Path

import duckdb
import yaml


def main() -> None:
    cfg = yaml.safe_load(Path("configs/pipeline.yaml").read_text(encoding="utf-8"))
    db_path = cfg["paths"]["metadata_db"]
    out_path = Path("logs/idempotency_evidence_report.json")
    out_path.parent.mkdir(parents=True, exist_ok=True)

    con = duckdb.connect(db_path)
    runs = con.execute(
        """
        SELECT run_id, status, incremental_rows, fact_rows
        FROM pipeline_runs
        ORDER BY run_id DESC
        LIMIT 2
        """
    ).fetchall()
    state = con.execute(
        """
        SELECT pipeline_name, last_watermark
        FROM pipeline_state
        WHERE pipeline_name = ?
        """,
        [cfg["app_name"]],
    ).fetchone()
    con.close()

    if len(runs) < 2:
        raise AssertionError("Need at least 2 runs. Execute: make pipeline twice")

    latest, previous = runs[0], runs[1]
    latest_incremental_zero = int(latest[2]) == 0
    watermark_present = state is not None and state[1] is not None
    no_duplicate_growth = int(latest[3]) == int(previous[3])

    report = {
        "latest_run_id": latest[0],
        "previous_run_id": previous[0],
        "latest_status": latest[1],
        "latest_incremental_rows": int(latest[2]),
        "latest_fact_rows": int(latest[3]),
        "previous_fact_rows": int(previous[3]),
        "latest_incremental_zero": latest_incremental_zero,
        "watermark_present": watermark_present,
        "watermark_value": int(state[1]) if watermark_present else None,
        "no_duplicate_fact_growth": no_duplicate_growth,
        "idempotent_rerun_verified": latest_incremental_zero and no_duplicate_growth and watermark_present,
    }
    out_path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")

    if not report["idempotent_rerun_verified"]:
        raise AssertionError("Idempotency evidence check failed.")
    print(str(out_path))


if __name__ == "__main__":
    main()
