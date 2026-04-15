# Amazon Incremental Ingestion and Orchestration Pipeline

**This project builds an end-to-end incremental batch pipeline that ingests Amazon reviews, enforces quality tiers, supports idempotent re-runs, and exposes operational evidence through metrics, alerts, and metadata tables.**

**This project delivers a production-style incremental data engineering pipeline with measurable outcomes: it processes 568,454 Amazon review rows end-to-end, preserves 568,454 clean rows and 568,454 fact rows with no unintended shrink or inflation, and proves rerun idempotency with 0 incremental rows on repeat execution. It also demonstrates strong operational quality by persisting watermark state, recording quality-tier results, and generating objective evidence artifacts (`metrics_report`, `idempotency_evidence_report`, `alerts.jsonl`) that confirm stable recovery behavior and governance readiness.**

## Dataset source

Kaggle dataset: [Amazon Product Reviews Dataset](https://www.kaggle.com/datasets/arhamrumi/amazon-product-reviews)

Local source file:

| File | Rows (latest run evidence) | Column examples |
|---|---:|---|
| `data/raw/Reviews.csv` | 568,454 | `Id`, `ProductId`, `UserId`, `Score`, `Time`, `Summary`, `Text` |

## Pipeline steps

1. **Input setup**: Read review source from `data/raw/Reviews.csv`.
2. **Metadata bootstrap**: Initialize DuckDB metadata tables (`pipeline_runs`, `pipeline_state`, `quality_results`).
3. **Incremental filter**: Use watermark (`Id`) and chunked reads for incremental extraction.
4. **Bronze persistence**: Append/merge incremental records into Bronze parquet.
5. **Silver cleaning**: Enforce key non-nulls, score bounds, and latest-record deduplication.
6. **Gold modeling**: Build canonical fact table with typed analytical columns.
7. **Quality tiers**: Evaluate blocking and warning checks and persist quality outcomes.
8. **State update**: Upsert latest watermark for next incremental cycle.
9. **Alert emission**: Write non-blocking alert events to `logs/alerts.jsonl` (optional webhook).
10. **Idempotency evidence**: Verify zero incremental rows and stable fact size across reruns.

## Outputs and evidence

The values below are evidence from a recent successful run and may vary by dataset version, local environment, and rerun timing.

| Metric | Value | Evidence file |
|---|---:|---|
| Latest run status (example) | success | `logs/metrics_report.json` |
| Input rows (example) | 568,454 | `logs/metrics_report.json` |
| Incremental rows on rerun (example) | 0 | `logs/metrics_report.json` |
| Clean rows (example) | 568,454 | `logs/metrics_report.json` |
| Fact rows (example) | 568,454 | `logs/metrics_report.json` |
| Quality passed (example) | true | `logs/metrics_report.json` |
| Idempotent rerun verified (example) | true | `logs/idempotency_evidence_report.json` |
| Watermark present (example) | true | `logs/idempotency_evidence_report.json` |
| No duplicate fact growth (example) | true | `logs/idempotency_evidence_report.json` |

## Run

```bash
make pipeline
make test
make validate
make idempotency-evidence
```

Airflow orchestration (optional runtime layer):

```bash
make run
```

## Project directory

| Path | Description |
|---|---|
| `configs/pipeline.yaml` | Incremental, quality, path, and alert configs |
| `src/orchestration/run_pipeline.py` | Main incremental pipeline and quality orchestration |
| `src/utils/metrics_report.py` | Latest run + quality summary export |
| `scripts/idempotency_evidence_report.py` | Two-run idempotency verification report |
| `dags/amazon_pipeline_dag.py` | Airflow DAG wrapper |
| `tests/test_incremental_pipeline.py` | Incremental, warning, and alert behavior tests |
| `tests/test_amazon_smoke.py` | Basic config smoke test |
| `data/bronze/reviews_incremental.parquet` | Incremental ingestion layer |
| `data/silver/reviews_clean.parquet` | Cleaned canonical review layer |
| `data/gold/fact_reviews.parquet` | Analytical fact table |
| `data/gold/metadata.duckdb` | Metadata and quality tracking store |
| `logs/metrics_report.json` | Latest run summary |
| `logs/idempotency_evidence_report.json` | Idempotency evidence |
| `logs/alerts.jsonl` | Non-blocking alert stream |
