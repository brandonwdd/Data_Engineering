import json
from datetime import datetime, timedelta
from pathlib import Path
import random
import time

import pandas as pd
import yaml
from kafka import KafkaProducer


def build_event_time(base_time: datetime, idx: int, is_late_event: bool) -> str:
    offset_seconds = int(idx % 300)
    if is_late_event:
        offset_seconds -= 12 * 60
    return (base_time + timedelta(seconds=offset_seconds)).isoformat()


def main() -> None:
    start_ts = time.perf_counter()
    with open("configs/pipeline.yaml", "r", encoding="utf-8") as f:
        cfg = yaml.safe_load(f)
    df = pd.read_csv(cfg["paths"]["dataset_csv"])
    producer = KafkaProducer(
        bootstrap_servers=cfg["kafka"]["bootstrap_servers"],
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    Path("logs").mkdir(parents=True, exist_ok=True)
    max_events = int(cfg["producer"]["max_events"])
    late_ratio = float(cfg["producer"]["late_event_ratio"])
    base_time = datetime.utcnow()
    sent = 0

    for idx, row in df.head(max_events).iterrows():
        is_late_event = random.random() < late_ratio
        event = {
            "event_id": f"{row['app_id']}-{idx}",
            "app_id": int(row["app_id"]),
            "app_name": str(row["app_name"]),
            "review_score": float(row["review_score"]),
            "review_votes": int(row["review_votes"]),
            "event_time": build_event_time(base_time, idx, is_late_event),
            "is_late_event": is_late_event,
        }
        producer.send(cfg["kafka"]["topic"], event)
        sent += 1
    producer.flush()

    metrics = {
        "events_sent": sent,
        "late_event_ratio_target": late_ratio,
        "duration_seconds": round(time.perf_counter() - start_ts, 3),
    }
    with open("logs/producer_metrics.json", "w", encoding="utf-8") as f:
        json.dump(metrics, f, ensure_ascii=False, indent=2)


if __name__ == "__main__":
    main()
