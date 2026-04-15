import json
from pathlib import Path


def main() -> None:
    out_path = Path("logs/metrics_report.json")
    out_path.parent.mkdir(parents=True, exist_ok=True)

    producer_path = Path("logs/producer_metrics.json")
    stream_path = Path("logs/stream_run_metrics.json")

    producer_metrics = {}
    stream_metrics = {}
    if producer_path.exists():
        producer_metrics = json.loads(producer_path.read_text(encoding="utf-8"))
    if stream_path.exists():
        stream_metrics = json.loads(stream_path.read_text(encoding="utf-8"))

    metrics = {
        "project": "steam",
        "producer_metrics": producer_metrics,
        "stream_metrics": stream_metrics,
        "notes": "Run make produce and stream job before validate for full metrics.",
    }
    out_path.write_text(json.dumps(metrics, ensure_ascii=False, indent=2), encoding="utf-8")
    print(str(out_path))


if __name__ == "__main__":
    main()
