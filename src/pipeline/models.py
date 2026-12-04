"""Modbus register decoding and Pydantic v2 telemetry event contracts."""

from datetime import datetime, timezone
import json
from typing import Literal, Sequence
from uuid import UUID, NAMESPACE_URL, uuid5

from pydantic import BaseModel, Field, ValidationError, field_validator


class PoisonMessageError(Exception):
    """Raised when a raw telemetry payload cannot be decoded or validated."""


def decode_registers(registers: Sequence[int]) -> dict[str, float | int]:
    """Decode the 5 holding registers produced by mock-modbus-sim.

    Register layout:
      0: temperature  INT16  / 10  (deg C)
      1: pressure     UINT16 / 10  (bar)
      2: power        UINT16       (W)
      3: frequency    UINT16 / 100 (Hz)
      4: status       UINT16       (0 = OK, 1 = warning)
    """
    if len(registers) != 5:
        raise ValueError(f"Expected 5 Modbus holding registers, got {len(registers)}")

    temp_raw = int(registers[0])
    if temp_raw >= 32768:
        temp_raw -= 65536

    return {
        "temperature_c": round(temp_raw / 10.0, 2),
        "pressure_bar": round(int(registers[1]) / 10.0, 2),
        "power_w": float(registers[2]),
        "frequency_hz": round(int(registers[3]) / 100.0, 3),
        "status": int(registers[4]),
    }


def _normalize_utc(value: datetime) -> datetime:
    """Reject naive datetimes and normalize timezone-aware inputs to UTC."""
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("observed_at must include an explicit timezone offset or Z")
    return value.astimezone(timezone.utc)


def make_event_id(device_id: int, observed_at: datetime) -> UUID:
    """Generate a deterministic UUIDv5 from (device_id, UTC observed_at)."""
    utc_ts = _normalize_utc(observed_at).isoformat()
    return uuid5(NAMESPACE_URL, f"modbus:{device_id}:{utc_ts}")


class TelemetryEvent(BaseModel):
    """Canonical validated telemetry event published to RabbitMQ and persisted to sinks."""

    schema_version: Literal[1] = 1
    event_id: UUID
    device_id: int = Field(ge=1)
    observed_at: datetime
    temperature_c: float = Field(ge=-50.0, le=120.0)
    pressure_bar: float = Field(ge=0.0, le=100.0)
    power_w: float = Field(ge=0.0, le=65535.0)
    frequency_hz: float = Field(ge=40.0, le=65.0)
    status: Literal[0, 1]

    @field_validator("observed_at")
    @classmethod
    def require_tz_and_normalize_utc(cls, value: datetime) -> datetime:
        """Reject naive datetimes and normalize timezone-aware inputs to UTC."""
        return _normalize_utc(value)


def parse_telemetry_message(body: bytes) -> TelemetryEvent:
    """Decode raw UTF-8 JSON bytes and validate against TelemetryEvent."""
    try:
        raw = json.loads(body.decode("utf-8"))
        return TelemetryEvent.model_validate(raw)
    except (UnicodeDecodeError, json.JSONDecodeError, ValidationError) as exc:
        raise PoisonMessageError(str(exc)) from exc
