from datetime import datetime

from src.ingestion.producer import build_event_time


def test_late_event_timestamp_is_older_than_regular_event() -> None:
    base = datetime(2026, 1, 1, 0, 0, 0)
    regular = datetime.fromisoformat(build_event_time(base, idx=60, is_late_event=False))
    late = datetime.fromisoformat(build_event_time(base, idx=60, is_late_event=True))
    assert late < regular
    assert (regular - late).total_seconds() >= 600


def test_out_of_order_event_sequence_possible() -> None:
    base = datetime(2026, 1, 1, 0, 0, 0)
    event_a = datetime.fromisoformat(build_event_time(base, idx=1, is_late_event=False))
    event_b = datetime.fromisoformat(build_event_time(base, idx=2, is_late_event=True))
    # Simulates arrival order A then B while B carries older event_time
    assert event_b < event_a
