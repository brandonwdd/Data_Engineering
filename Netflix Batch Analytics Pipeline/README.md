# Netflix Batch Analytics Pipeline

**This project builds an end-to-end batch analytics pipeline that transforms raw Netflix ratings and movie metadata into curated Bronze/Silver/Gold layers and analytical DuckDB tables for downstream reporting and decision support.**

**This project demonstrates a strong batch analytics architecture with quantified performance and quality: it processes 17,337,458 ratings rows and 17,770 movie rows, produces 1,350 top-movie records and 143,458 user-activity records, and completed a recent full run in 266.897 seconds. It also shows reliable pipeline discipline through enforced quality gates (`rating_range_enforced`, `null_rating_ratio_ok`, `clean_to_raw_ratio_ok`) and a dedicated performance gate script, making the output not only analytically useful but also operationally trustworthy for repeat runs.**

## Dataset source

Kaggle dataset: [Netflix Movie Rating Dataset](https://www.kaggle.com/datasets/rishitjavia/netflix-movie-rating-dataset)

Local CSV sources placed under `data/raw/`:

| File | Rows (latest run evidence) | Column examples |
|---|---:|---|
| `data/raw/Netflix_Dataset_Rating.csv` | 17,337,458 | `User_ID`, `Movie_ID`, `Rating` |
| `data/raw/Netflix_Dataset_Movie.csv` | 17,770 | `Movie_ID`, `Year`, `Name` |

## Pipeline steps

1. **Input setup**: Load `ratings_csv` and `movies_csv` from `configs/pipeline.yaml`.
2. **Raw ingestion**: Write raw snapshots as Spark parquet datasets under `data/bronze/ratings.parquet/` and `data/bronze/movies.parquet/`.
3. **Data cleaning**: Enforce typed schema, remove null keys, enforce rating bounds, and deduplicate.
4. **Silver outputs**: Persist cleaned datasets to `data/silver/*`.
5. **Gold modeling**: Build `top_movies` and `user_activity` aggregates.
6. **Analytical serving**: Load Gold parquet outputs into DuckDB tables.
7. **Quality checks**: Enforce `rating_range_enforced`, `null_rating_ratio_ok`, `clean_to_raw_ratio_ok`.
8. **Performance logging**: Persist run diagnostics to `logs/netflix_performance.json`.
9. **Metrics export**: Generate `logs/metrics_report.json`.
10. **Gate enforcement**: Run `scripts/performance_gate.py` to enforce runtime and quality thresholds.

## Outputs and model evidence

The values below are evidence from a recent successful run and can change with input files, Spark runtime conditions, and hardware.

| Metric | Value | Evidence file |
|---|---:|---|
| Pipeline status (example) | success | `logs/netflix_performance.json` |
| Runtime seconds (example) | 266.897 | `logs/netflix_performance.json` |
| Ratings raw rows (example) | 17,337,458 | `logs/netflix_performance.json` |
| Ratings clean rows (example) | 17,337,458 | `logs/netflix_performance.json` |
| Movies raw rows (example) | 17,770 | `logs/netflix_performance.json` |
| Top movies rows (example) | 1,350 | `logs/metrics_report.json` |
| User activity rows (example) | 143,458 | `logs/metrics_report.json` |
| Raw null rating ratio (example) | 0.0 | `logs/netflix_performance.json` |
| Clean-to-raw ratio (example) | 1.0 | `logs/netflix_performance.json` |
| Quality checks all passed (example) | true | `logs/netflix_performance.json` |

## Run

```bash
make run
make test
make validate
make perf-gate
```

## Project directory

| Path | Description |
|---|---|
| `configs/pipeline.yaml` | Pipeline paths, quality thresholds, runtime limit |
| `src/orchestration/run_pipeline.py` | Main batch ETL and quality/performance logging |
| `src/utils/metrics_report.py` | Metrics export from DuckDB tables |
| `scripts/performance_gate.py` | Runtime + quality gate enforcement |
| `tests/test_netflix_data_quality_regression.py` | Real-data quality regression checks |
| `data/bronze/*.parquet/` | Raw layer parquet dataset directories |
| `data/silver/*.parquet/` | Cleaned layer parquet dataset directories |
| `data/gold/*.parquet/` | Gold parquet dataset directories |
| `data/gold/netflix_analytics.duckdb` | Analytical serving store |
| `logs/netflix_performance.json` | Full run diagnostics |
| `logs/metrics_report.json` | Summary metrics for latest run |
