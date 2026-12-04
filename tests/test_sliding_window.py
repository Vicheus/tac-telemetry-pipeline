from datetime import datetime, timezone, timedelta
from uuid import uuid4
import pytest

from pipeline.models import TelemetryEvent
from pipeline.window import RollingWindowAggregator, RollingAggregate


def make_test_event(device_id: int, observed_at: datetime, power_w: float = 100.0, frequency_hz: float = 50.0, status: int = 0) -> TelemetryEvent:
    return TelemetryEvent(
        schema_version=1,
        event_id=uuid4(),
        device_id=device_id,
        observed_at=observed_at,
        temperature_c=25.0,
        pressure_bar=10.0,
        power_w=power_w,
        frequency_hz=frequency_hz,
        status=status,
    )


def test_sliding_window_emissions_and_stats():
    aggregator = RollingWindowAggregator(window_seconds=60, step_seconds=10, buffer_seconds=120)
    device_id = 1
    base_time = datetime(2026, 12, 4, 12, 0, 0, tzinfo=timezone.utc)

    # Send events spanning 0s, 10s, 20s
    ev1 = make_test_event(device_id, base_time, power_w=100.0, frequency_hz=50.1, status=0)
    ev2 = make_test_event(device_id, base_time + timedelta(seconds=10), power_w=200.0, frequency_hz=49.8, status=1)

    res1 = aggregator.add_event(ev1)
    # First event sets watermark at base_time. Window end = base_time, window start = base_time - 60s.
    # ev1 is at window_start < ev1.observed_at <= window_end (i.e. 11:59:00 < 12:00:00 <= 12:00:00 is False! Wait, window is (11:59:00, 12:00:00], so ev1 at 12:00:00 is IN the window ending at 12:00:00).
    assert len(res1) == 1
    agg = res1[0]
    assert agg.sample_count == 1
    assert agg.power_avg_w == 100.0
    assert agg.power_min_w == 100.0
    assert agg.power_max_w == 100.0
    assert agg.power_std_w == 0.0  # Single sample window has power_std_w == 0.0
    assert agg.warning_count == 0
    assert agg.frequency_max_dev_hz == pytest.approx(0.1)

    # Add second event at base_time + 10s
    res2 = aggregator.add_event(ev2)
    # Watermark advances to 12:00:10. Emits window ending at 12:00:10.
    assert len(res2) >= 1
    # Find aggregate for window_end 12:00:10
    agg_10 = next((a for a in res2 if a.window_end == base_time + timedelta(seconds=10)), None)
    assert agg_10 is not None
    assert agg_10.sample_count == 2
    assert agg_10.warning_count == 1
    assert agg_10.power_avg_w == 150.0
    assert agg_10.power_min_w == 100.0
    assert agg_10.power_max_w == 200.0
    assert agg_10.power_std_w > 0.0


def test_duplicate_event_id_deduplication():
    aggregator = RollingWindowAggregator(window_seconds=60, step_seconds=10, buffer_seconds=120)
    device_id = 1
    base_time = datetime(2026, 12, 4, 12, 0, 0, tzinfo=timezone.utc)

    shared_id = uuid4()
    ev = TelemetryEvent(
        schema_version=1,
        event_id=shared_id,
        device_id=device_id,
        observed_at=base_time,
        temperature_c=25.0,
        pressure_bar=10.0,
        power_w=100.0,
        frequency_hz=50.0,
        status=0,
    )

    res_first = aggregator.add_event(ev)
    assert len(res_first) == 1

    # Duplicate event_id should return [] and not double-count
    res_dup = aggregator.add_event(ev)
    assert res_dup == []


def test_late_arrival_self_healing():
    aggregator = RollingWindowAggregator(window_seconds=60, step_seconds=10, buffer_seconds=120)
    device_id = 1
    base_time = datetime(2026, 12, 4, 12, 0, 0, tzinfo=timezone.utc)

    # Advance watermark to 12:02:00
    ev_ahead = make_test_event(device_id, base_time + timedelta(minutes=2), power_w=100.0)
    aggregator.add_event(ev_ahead)

    # Now inject a late event at 12:01:30 (30s out-of-order, within buffer_seconds=120)
    ev_late = make_test_event(device_id, base_time + timedelta(minutes=1, seconds=30), power_w=300.0, status=1)
    res_late = aggregator.add_event(ev_late)

    # Should trigger self-healing re-emission of affected already-emitted windows
    assert len(res_late) == 1
    healed = res_late[0]
    assert healed.window_end == base_time + timedelta(minutes=2)
    assert healed.sample_count == 2
    assert healed.warning_count == 1
    assert healed.power_avg_w == pytest.approx(200.0)


def test_event_older_than_buffer_skipped():
    aggregator = RollingWindowAggregator(window_seconds=60, step_seconds=10, buffer_seconds=120)
    device_id = 1
    base_time = datetime(2026, 12, 4, 12, 5, 0, tzinfo=timezone.utc)

    # Advance watermark to 12:05:00
    aggregator.add_event(make_test_event(device_id, base_time))

    # Inject an event older than buffer_seconds (>120s behind watermark, e.g. at 12:02:00)
    ev_ancient = make_test_event(device_id, base_time - timedelta(seconds=180))
    res_ancient = aggregator.add_event(ev_ancient)
    assert res_ancient == []
