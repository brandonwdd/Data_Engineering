from datetime import datetime, timezone
import json
from pathlib import Path
import time
from urllib import request

import duckdb
import pandas as pd
import yaml


def _ensure_metadata_tables(con: duckdb.DuckDBPyConnection) -> None:
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS pipeline_runs(
            run_id BIGINT,
            run_started_at TIMESTAMP,
            run_finished_at TIMESTAMP,
            status VARCHAR,
            input_rows BIGINT,
            incremental_rows BIGINT,
            clean_rows BIGINT,
            fact_rows BIGINT,
            quality_passed BOOLEAN,
            duration_seconds DOUBLE
        )
        """
    )
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS pipeline_state(
            pipeline_name VARCHAR PRIMARY KEY,
            last_watermark BIGINT,
            last_success_at TIMESTAMP
        )
        """
    )
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS quality_results(
            run_id BIGINT,
            check_name VARCHAR,
            severity VARCHAR,
            status BOOLEAN,
            failed_count BIGINT,
            message VARCHAR,
            checked_at TIMESTAMP
        )
        """
    )


def _get_last_watermark(con: duckdb.DuckDBPyConnection, pipeline_name: str) -> int:
    row = con.execute(
        "SELECT COALESCE(last_watermark, 0) FROM pipeline_state WHERE pipeline_name = ?",
        [pipeline_name],
    ).fetchone()
    return int(row[0]) if row else 0


def _upsert_watermark(con: duckdb.DuckDBPyConnection, pipeline_name: str, watermark: int) -> None:
    con.execute(
        """
        INSERT INTO pipeline_state(pipeline_name, last_watermark, last_success_at)
        VALUES (?, ?, ?)
        ON CONFLICT (pipeline_name) DO UPDATE
        SET last_watermark = excluded.last_watermark,
            last_success_at = excluded.last_success_at
        """,
        [pipeline_name, watermark, datetime.now(timezone.utc)],
    )


def _run_quality_checks(bronze: pd.DataFrame, clean: pd.DataFrame, fact: pd.DataFrame, cfg_quality: dict) -> list[dict]:
    checks = []
    checks.append(
        {
            "check_name": "user_id_not_null",
            "severity": "blocking",
            "status": int(fact["user_id"].isna().sum()) == 0,
            "failed_count": int(fact["user_id"].isna().sum()),
            "message": "user_id must not be null",
        }
    )
    checks.append(
        {
            "check_name": "product_id_not_null",
            "severity": "blocking",
            "status": int(fact["product_id"].isna().sum()) == 0,
            "failed_count": int(fact["product_id"].isna().sum()),
            "message": "product_id must not be null",
        }
    )
    out_of_range = int(((fact["score"] < cfg_quality["score_min"]) | (fact["score"] > cfg_quality["score_max"])).sum())
    checks.append(
        {
            "check_name": "score_range",
            "severity": "blocking",
            "status": out_of_range == 0,
            "failed_count": out_of_range,
            "message": f"score must be between {cfg_quality['score_min']} and {cfg_quality['score_max']}",
        }
    )
    duplicate_reviews = int(fact["review_id"].duplicated().sum())
    checks.append(
        {
            "check_name": "review_id_unique",
            "severity": "blocking",
            "status": duplicate_reviews == 0,
            "failed_count": duplicate_reviews,
            "message": "review_id must be unique",
        }
    )

    clean_ratio = (len(clean) / len(bronze)) if len(bronze) else 1.0
    checks.append(
        {
            "check_name": "clean_ratio_warning",
            "severity": "warning",
            "status": clean_ratio >= cfg_quality["warning"]["min_clean_ratio"],
            "failed_count": 0 if clean_ratio >= cfg_quality["warning"]["min_clean_ratio"] else 1,
            "message": f"clean ratio={clean_ratio:.4f}, threshold={cfg_quality['warning']['min_clean_ratio']}",
        }
    )
    null_time_ratio = float(fact["time"].isna().sum() / len(fact)) if len(fact) else 0.0
    checks.append(
        {
            "check_name": "null_time_ratio_warning",
            "severity": "warning",
            "status": null_time_ratio <= cfg_quality["warning"]["max_null_time_ratio"],
            "failed_count": int(fact["time"].isna().sum()),
            "message": f"null time ratio={null_time_ratio:.4f}, threshold={cfg_quality['warning']['max_null_time_ratio']}",
        }
    )
    return checks


def _emit_alerts(config: dict, run_id: int, status: str, blocking_failed: list[dict], warning_failed: list[dict]) -> None:
    alerts_cfg = config.get("alerts", {})
    Path("logs").mkdir(parents=True, exist_ok=True)
    payload = {
        "run_id": int(run_id),
        "status": status,
        "blocking_failed": [c["check_name"] for c in blocking_failed],
        "warning_failed": [c["check_name"] for c in warning_failed],
        "emitted_at": datetime.now(timezone.utc).isoformat(),
    }

    log_path = Path(alerts_cfg.get("alert_log_path", "logs/alerts.jsonl"))
    with log_path.open("a", encoding="utf-8") as f:
        f.write(json.dumps(payload, ensure_ascii=False) + "\n")

    if alerts_cfg.get("enable_webhook") and alerts_cfg.get("webhook_url"):
        data = json.dumps(payload).encode("utf-8")
        req = request.Request(
            alerts_cfg["webhook_url"],
            data=data,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with request.urlopen(req, timeout=5):
                pass
        except Exception:
            # Non-blocking alerting path should never break data pipeline.
            pass


def run_pipeline(config_path: str = "configs/pipeline.yaml") -> None:
    started_at = datetime.now(timezone.utc)
    start_ts = time.perf_counter()

    with open(config_path, "r", encoding="utf-8") as f:
        cfg = yaml.safe_load(f)
    p = cfg["paths"]
    q = cfg["quality"]
    inc = cfg["incremental"]

    for d in ("data/bronze", "data/silver", "data/gold", "logs"):
        Path(d).mkdir(parents=True, exist_ok=True)

    con = duckdb.connect(p["metadata_db"])
    _ensure_metadata_tables(con)
    run_id = con.execute("SELECT COALESCE(MAX(run_id), 0) + 1 FROM pipeline_runs").fetchone()[0]
    last_watermark = _get_last_watermark(con, cfg["app_name"])

    input_rows = 0
    chunks = []
    for chunk in pd.read_csv(p["reviews_csv"], chunksize=int(inc["chunk_size"])):
        input_rows += len(chunk)
        filtered = chunk[chunk[inc["watermark_column"]] > last_watermark]
        if not filtered.empty:
            chunks.append(filtered)

    incremental_df = pd.concat(chunks, ignore_index=True) if chunks else pd.DataFrame()
    incremental_rows = len(incremental_df)

    if incremental_rows > 0:
        incremental_df["ingestion_ts"] = datetime.now(timezone.utc).isoformat()
        incremental_df["run_id"] = int(run_id)

        if Path(p["bronze_path"]).exists():
            bronze_hist = pd.read_parquet(p["bronze_path"])
            bronze = pd.concat([bronze_hist, incremental_df], ignore_index=True)
            bronze = bronze.sort_values(["Id", "ingestion_ts"]).drop_duplicates(subset=["Id"], keep="last")
        else:
            bronze = incremental_df
        bronze.to_parquet(p["bronze_path"], index=False)
    elif Path(p["bronze_path"]).exists():
        bronze = pd.read_parquet(p["bronze_path"])
    else:
        bronze = pd.DataFrame(columns=["Id", "ProductId", "UserId", "Score", "Time"])

    clean = (
        bronze.dropna(subset=["UserId", "ProductId"])
        .loc[(bronze["Score"] >= q["score_min"]) & (bronze["Score"] <= q["score_max"])]
        .sort_values(["Id"])
        .drop_duplicates(subset=["Id"], keep="last")
    )
    clean.to_parquet(p["silver_path"], index=False)

    fact = pd.DataFrame(
        {
            "review_id": clean["Id"].astype("int64", errors="ignore"),
            "product_id": clean["ProductId"].astype("string"),
            "user_id": clean["UserId"].astype("string"),
            "score": clean["Score"].astype("float64"),
            "time": pd.to_datetime(clean["Time"], unit="s", errors="coerce"),
        }
    )
    fact.to_parquet(p["gold_path"], index=False)

    checks = _run_quality_checks(bronze, clean, fact, q)
    blocking_failed = [c for c in checks if c["severity"] == "blocking" and not c["status"]]
    warning_failed = [c for c in checks if c["severity"] == "warning" and not c["status"]]
    quality_passed = len(blocking_failed) == 0

    now = datetime.now(timezone.utc)
    for check in checks:
        con.execute(
            "INSERT INTO quality_results VALUES (?, ?, ?, ?, ?, ?, ?)",
            [
                run_id,
                check["check_name"],
                check["severity"],
                bool(check["status"]),
                int(check["failed_count"]),
                check["message"],
                now,
            ],
        )

    if incremental_rows > 0:
        new_watermark = int(incremental_df[inc["watermark_column"]].max())
        _upsert_watermark(con, cfg["app_name"], new_watermark)

    duration_seconds = time.perf_counter() - start_ts
    finished_at = datetime.now(timezone.utc)
    status = "success" if quality_passed and len(warning_failed) == 0 else ("success_with_warnings" if quality_passed else "failed_quality")
    con.execute(
        "INSERT INTO pipeline_runs VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [
            int(run_id),
            started_at,
            finished_at,
            status,
            int(input_rows),
            int(incremental_rows),
            int(len(clean)),
            int(len(fact)),
            bool(quality_passed),
            float(duration_seconds),
        ],
    )
    con.close()
    _emit_alerts(cfg, run_id=int(run_id), status=status, blocking_failed=blocking_failed, warning_failed=warning_failed)

    if not quality_passed:
        failed_names = [c["check_name"] for c in blocking_failed]
        raise RuntimeError(f"Blocking quality checks failed: {failed_names}")


if __name__ == "__main__":
    run_pipeline()
