run:
	docker compose up --build netflix-etl

test:
	docker compose run --rm netflix-etl pytest -q

validate:
	docker compose run --rm netflix-etl python src/utils/metrics_report.py

perf-gate:
	docker compose run --rm netflix-etl python scripts/performance_gate.py
