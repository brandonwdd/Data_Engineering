run:
	docker compose -f docker/docker-compose.yml up -d

pipeline:
	python src/orchestration/run_pipeline.py

test:
	pytest -q

validate:
	python src/utils/metrics_report.py

idempotency-evidence:
	python scripts/idempotency_evidence_report.py
