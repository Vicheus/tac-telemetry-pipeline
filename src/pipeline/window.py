"""Event-time sliding-window aggregator with late-arrival self-healing."""

from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
import statistics
from typing import Dict, List, Optional, Set
from uuid import UUID

from pipeline.models import TelemetryEvent


@dataclass(frozen=True)
class RollingAggregate:
    """Computed rolling window summary for one device and window_end."""

    device_id: int
    window_start: datetime
    window_end: datetime
    sample_count: int
    warning_count: int
    power_avg_w: float
    power_min_w: float
    power_max_w: float
    power_std_w: float
    frequency_avg_hz: float
    frequency_min_hz: float
    frequency_max_hz: float
    frequency_max_dev_hz: float


@dataclass
class _DeviceState:
    events: Dict[UUID, TelemetryEvent] = field(default_factory=dict)
    max_observed_at: Optional[datetime] = None
    last_emitted_end: Optional[datetime] = None
    emitted_ends: Set[datetime] = field(default_factory=set)


class RollingWindowAggregator:
    """Computes sliding 60s windows at 10s event-time steps per device.

    Maintains a bounded in-memory buffer of (buffer_seconds + window_seconds) so
    out-of-order bursts arriving within buffer_seconds recompute and return
    affected windows for idempotent UPSERT into PostgreSQL.
    """

    def __init__(
        self,
        window_seconds: int = 60,
        step_seconds: int = 10,
        buffer_seconds: int = 120,
    ) -> None:
        if window_seconds <= 0 or step_seconds <= 0 or buffer_seconds < window_seconds:
            raise ValueError("Invalid window/step/buffer configuration")
        self.window_delta = timedelta(seconds=window_seconds)
        self.step_seconds = step_seconds
        self.step_delta = timedelta(seconds=step_seconds)
        self.buffer_delta = timedelta(seconds=buffer_seconds)
        self.retention_delta = timedelta(seconds=buffer_seconds + window_seconds)
        self._devices: Dict[int, _DeviceState] = {}

    def _floor_step(self, dt: datetime) -> datetime:
        utc = dt.astimezone(timezone.utc)
        floored_sec = (int(utc.timestamp()) // self.step_seconds) * self.step_seconds
        return datetime.fromtimestamp(floored_sec, tz=timezone.utc)

    def _compute_window(
        self, device_id: int, state: _DeviceState, window_end: datetime
    ) -> Optional[RollingAggregate]:
        window_start = window_end - self.window_delta
        in_window = [
            ev
            for ev in state.events.values()
            if window_start < ev.observed_at <= window_end
        ]
        if not in_window:
            return None

        powers = [ev.power_w for ev in in_window]
        freqs = [ev.frequency_hz for ev in in_window]
        warnings = sum(1 for ev in in_window if ev.status == 1)

        return RollingAggregate(
            device_id=device_id,
            window_start=window_start,
            window_end=window_end,
            sample_count=len(in_window),
            warning_count=warnings,
            power_avg_w=statistics.fmean(powers),
            power_min_w=min(powers),
            power_max_w=max(powers),
            power_std_w=statistics.pstdev(powers) if len(powers) > 1 else 0.0,
            frequency_avg_hz=statistics.fmean(freqs),
            frequency_min_hz=min(freqs),
            frequency_max_hz=max(freqs),
            frequency_max_dev_hz=max(abs(f - 50.0) for f in freqs),
        )

    def add_event(self, event: TelemetryEvent) -> List[RollingAggregate]:
        """Ingest one validated event and return newly emitted or updated windows."""
        state = self._devices.setdefault(event.device_id, _DeviceState())

        if event.event_id in state.events:
            return []

        if state.max_observed_at is not None:
            late_cutoff = state.max_observed_at - self.buffer_delta
            if event.observed_at < late_cutoff:
                return []

        state.events[event.event_id] = event

        results: List[RollingAggregate] = []

        if state.max_observed_at is None or event.observed_at > state.max_observed_at:
            state.max_observed_at = event.observed_at
            watermark_step = self._floor_step(state.max_observed_at)

            if state.last_emitted_end is None:
                candidate = watermark_step
            else:
                min_candidate = watermark_step - self.buffer_delta
                candidate = max(state.last_emitted_end + self.step_delta, min_candidate)

            while candidate <= watermark_step:
                agg = self._compute_window(event.device_id, state, candidate)
                if agg is not None:
                    results.append(agg)
                    state.emitted_ends.add(candidate)
                state.last_emitted_end = candidate
                candidate += self.step_delta

            # Recompute any already-emitted windows touched by an out-of-order jump?
            # Here event advanced watermark, so no earlier emitted window contains event.observed_at.
        else:
            # Out-of-order late arrival within buffer_seconds: self-heal affected emitted windows.
            affected_ends = sorted(
                w_end
                for w_end in state.emitted_ends
                if (w_end - self.window_delta) < event.observed_at <= w_end
            )
            for w_end in affected_ends:
                agg = self._compute_window(event.device_id, state, w_end)
                if agg is not None:
                    results.append(agg)

        # Prune state beyond retention horizon.
        assert state.max_observed_at is not None
        prune_events_before = state.max_observed_at - self.retention_delta
        stale_ids = [
            eid for eid, ev in state.events.items() if ev.observed_at < prune_events_before
        ]
        for eid in stale_ids:
            del state.events[eid]

        prune_ends_before = state.max_observed_at - self.buffer_delta
        state.emitted_ends = {
            w_end for w_end in state.emitted_ends if w_end >= prune_ends_before
        }

        return results
