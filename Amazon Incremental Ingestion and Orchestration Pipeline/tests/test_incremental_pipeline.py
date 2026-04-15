from pathlib import Path

import duckdb
import pandas as pd
import yaml

from src.orchestration.run_pipeline import run_pipeline


def test_incremental_watermark_idempotent(tmp_path: Path) -> None:
    csv_path = tmp_path / "reviews.csv"
    metadata_db = tmp_path / "metadata.duckdb"
    bronze_path = tmp_path / "bronze.parquet"
    silver_path = tmp_path / "silver.parquet"
    gold_path = tmp_path / "gold.parquet"
    cfg_path = tmp_path / "pipeline.yaml"

    pd.DataFrame(
        [
            {"Id": 1, "ProductId": "p1", "UserId": "u1", "Score": 5, "Time": 1710000000},
            {"Id": 2, "ProductId": "p2", "UserId": "u2", "Score": 4, "Time": 1710000100},
        ]
    ).to_csv(csv_path, index=False)

    cfg = {
        "app_name": "amazon_data_platform",
        "paths": {
            "reviews_csv": str(csv_path),
            "bronze_path": str(bronze_path),
            "silver_path": str(silver_path),
            "gold_path": str(gold_path),
            "metadata_db": str(metadata_db),
        },
        "quality": {
            "score_min": 1,
            "score_max": 5,
            "warning": {"min_clean_ratio": 0.95, "max_null_time_ratio": 0.05},
        },
        "incremental": {"watermark_column": "Id", "chunk_size": 10},
        "alerts": {"enable_webhook": False, "webhook_url": "", "alert_log_path": str(tmp_path / "alerts.jsonl")},
    }
    cfg_path.write_text(yaml.safe_dump(cfg), encoding="utf-8")

    run_pipeline(str(cfg_path))
    run_pipeline(str(cfg_path))

    con = duckdb.connect(str(metadata_db))
    incremental_rows = con.execute("SELECT incremental_rows FROM pipeline_runs ORDER BY run_id").fetchall()
    con.close()

    assert incremental_rows[0][0] == 2
    assert incremental_rows[1][0] == 0


def test_quality_warning_does_not_fail_pipeline(tmp_path: Path) -> None:
    csv_path = tmp_path / "reviews_warning.csv"
    metadata_db = tmp_path / "metadata_warning.duckdb"
    bronze_path = tmp_path / "bronze_warning.parquet"
    silver_path = tmp_path / "silver_warning.parquet"
    gold_path = tmp_path / "gold_warning.parquet"
    cfg_path = tmp_path / "pipeline_warning.yaml"

    pd.DataFrame(
        [
            {"Id": 1, "ProductId": "p1", "UserId": "u1", "Score": 5, "Time": "bad_time"},
            {"Id": 2, "ProductId": "p2", "UserId": "u2", "Score": 4, "Time": "bad_time"},
        ]
    ).to_csv(csv_path, index=False)

    cfg = {
        "app_name": "amazon_data_platform_warning",
        "paths": {
            "reviews_csv": str(csv_path),
            "bronze_path": str(bronze_path),
            "silver_path": str(silver_path),
            "gold_path": str(gold_path),
            "metadata_db": str(metadata_db),
        },
        "quality": {
            "score_min": 1,
            "score_max": 5,
            "warning": {"min_clean_ratio": 0.95, "max_null_time_ratio": 0.05},
        },
        "incremental": {"watermark_column": "Id", "chunk_size": 10},
        "alerts": {"enable_webhook": False, "webhook_url": "", "alert_log_path": str(tmp_path / "alerts.jsonl")},
    }
    cfg_path.write_text(yaml.safe_dump(cfg), encoding="utf-8")

    run_pipeline(str(cfg_path))

    con = duckdb.connect(str(metadata_db))
    status = con.execute("SELECT status FROM pipeline_runs ORDER BY run_id DESC LIMIT 1").fetchone()[0]
    warning_rows = con.execute(
        "SELECT COUNT(*) FROM quality_results WHERE severity = 'warning' AND status = FALSE"
    ).fetchone()[0]
    con.close()

    assert status == "success_with_warnings"
    assert warning_rows >= 1


def test_alert_log_written(tmp_path: Path) -> None:
    csv_path = tmp_path / "reviews_alert.csv"
    metadata_db = tmp_path / "metadata_alert.duckdb"
    bronze_path = tmp_path / "bronze_alert.parquet"
    silver_path = tmp_path / "silver_alert.parquet"
    gold_path = tmp_path / "gold_alert.parquet"
    cfg_path = tmp_path / "pipeline_alert.yaml"
    alert_log_path = tmp_path / "alerts.jsonl"

    pd.DataFrame(
        [{"Id": 1, "ProductId": "p1", "UserId": "u1", "Score": 5, "Time": 1710000000}]
    ).to_csv(csv_path, index=False)

    cfg = {
        "app_name": "amazon_data_platform_alerts",
        "paths": {
            "reviews_csv": str(csv_path),
            "bronze_path": str(bronze_path),
            "silver_path": str(silver_path),
            "gold_path": str(gold_path),
            "metadata_db": str(metadata_db),
        },
        "quality": {
            "score_min": 1,
            "score_max": 5,
            "warning": {"min_clean_ratio": 0.95, "max_null_time_ratio": 0.05},
        },
        "incremental": {"watermark_column": "Id", "chunk_size": 10},
        "alerts": {"enable_webhook": False, "webhook_url": "", "alert_log_path": str(alert_log_path)},
    }
    cfg_path.write_text(yaml.safe_dump(cfg), encoding="utf-8")
    run_pipeline(str(cfg_path))
    assert alert_log_path.exists()
    assert alert_log_path.read_text(encoding="utf-8").strip() != ""
