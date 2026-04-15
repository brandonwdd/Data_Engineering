up:
	docker compose up --build -d zookeeper kafka

stream:
	docker compose up --build stream-job

produce:
	docker compose run --rm producer

test:
	docker compose run --rm producer pytest -q

validate:
	docker compose run --rm producer python src/utils/metrics_report.py

checkpoint-baseline:
	docker compose run --rm producer python scripts/checkpoint_recovery_consistency.py --mode save

checkpoint-compare:
	docker compose run --rm producer python scripts/checkpoint_recovery_consistency.py --mode compare

restart-stress:
	docker compose run --rm producer python scripts/restart_stress_validation.py

recovery-evidence:
	docker compose run --rm producer python scripts/recovery_evidence_report.py
