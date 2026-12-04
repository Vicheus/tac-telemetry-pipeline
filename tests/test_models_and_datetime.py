import pytest
from datetime import datetime, timezone, timedelta
import json
from pydantic import ValidationError
from uuid import UUID

from pipeline.models import (
    PoisonMessageError,
    TelemetryEvent,
    decode_registers,
    make_event_id,
    parse_telemetry_message,
)


def test_decode_registers():
    # Positive temp, pressure, power, frequency, status
    res = decode_registers([254, 101, 1120, 5002, 0])
    assert res == {
        "temperature_c": 25.4,
        "pressure_bar": 10.1,
        "power_w": 1120.0,
        "frequency_hz": 50.02,
        "status": 0,
    }

    # Negative two's complement temp (e.g. 65536 - 55 -> -5.5)
    res_neg = decode_registers([65536 - 55, 50, 500, 4995, 1])
    assert res_neg["temperature_c"] == -5.5
    assert res_neg["pressure_bar"] == 5.0
    assert res_neg["power_w"] == 500.0
    assert res_neg["frequency_hz"] == 49.95
    assert res_neg["status"] == 1

    # ValueError when register count != 5
    with pytest.raises(ValueError):
        decode_registers([254, 101, 1120, 5002])
    with pytest.raises(ValueError):
        decode_registers([254, 101, 1120, 5002, 0, 1])


def test_telemetry_event_validation():
    valid_dt = datetime(2026, 12, 4, 12, 0, 0, tzinfo=timezone.utc)
    dummy_id = UUID("12345678-1234-5678-1234-567812345678")

    # Rejects naive observed_at
    with pytest.raises(ValidationError):
        TelemetryEvent(
            event_id=dummy_id,
            device_id=1,
            observed_at=datetime(2026, 12, 4, 12, 0, 0),
            temperature_c=25.0,
            pressure_bar=10.0,
            power_w=100.0,
            frequency_hz=50.0,
            status=0,
        )

    # Converts +02:00 offset to timezone.utc
    dt_offset = datetime(2026, 12, 4, 14, 0, 0, tzinfo=timezone(timedelta(hours=2)))
    event = TelemetryEvent(
        event_id=dummy_id,
        device_id=1,
        observed_at=dt_offset,
        temperature_c=25.0,
        pressure_bar=10.0,
        power_w=100.0,
        frequency_hz=50.0,
        status=0,
    )
    assert event.observed_at.tzinfo == timezone.utc
    assert event.observed_at.hour == 12

    # Rejects out-of-range frequency_hz (0.0, 70.0)
    for bad_freq in [0.0, 39.9, 65.1, 70.0]:
        with pytest.raises(ValidationError):
            TelemetryEvent(
                event_id=dummy_id,
                device_id=1,
                observed_at=valid_dt,
                temperature_c=25.0,
                pressure_bar=10.0,
                power_w=100.0,
                frequency_hz=bad_freq,
                status=0,
            )

    # Rejects out-of-range power_w (-1.0)
    with pytest.raises(ValidationError):
        TelemetryEvent(
            event_id=dummy_id,
            device_id=1,
            observed_at=valid_dt,
            temperature_c=25.0,
            pressure_bar=10.0,
            power_w=-1.0,
            frequency_hz=50.0,
            status=0,
        )

    # Accepts status=1 (warning)
    event_warning = TelemetryEvent(
        event_id=dummy_id,
        device_id=1,
        observed_at=valid_dt,
        temperature_c=25.0,
        pressure_bar=10.0,
        power_w=100.0,
        frequency_hz=50.0,
        status=1,
    )
    assert event_warning.status == 1


def test_make_event_id_and_parse_message():
    dt1 = datetime(2026, 12, 4, 12, 0, 0, tzinfo=timezone.utc)
    dt2 = datetime(2026, 12, 4, 12, 0, 1, tzinfo=timezone.utc)

    id1 = make_event_id(1, dt1)
    id2 = make_event_id(1, dt2)
    id3 = make_event_id(2, dt1)

    # Deterministic and differs across timestamps/devices
    assert id1 == make_event_id(1, dt1)
    assert id1 != id2
    assert id1 != id3

    # Naive datetime in make_event_id raises ValueError
    with pytest.raises(ValueError):
        make_event_id(1, datetime(2026, 12, 4, 12, 0, 0))

    # parse_telemetry_message parses valid bytes and raises on malformed JSON
    valid_body = json.dumps({
        "event_id": str(id1),
        "device_id": 1,
        "observed_at": dt1.isoformat(),
        "temperature_c": 25.0,
        "pressure_bar": 10.0,
        "power_w": 100.0,
        "frequency_hz": 50.0,
        "status": 0,
    }).encode("utf-8")

    parsed = parse_telemetry_message(valid_body)
    assert parsed.event_id == id1

    malformed_body = b"not-json-bytes"
    with pytest.raises(PoisonMessageError) as exc_info:
        parse_telemetry_message(malformed_body)
    assert isinstance(exc_info.value.__cause__, json.JSONDecodeError)

    # Invalid UTF-8 bytes raise PoisonMessageError
    with pytest.raises(PoisonMessageError) as exc_info:
        parse_telemetry_message(b"\xff\xfe")
    assert isinstance(exc_info.value.__cause__, UnicodeDecodeError)

    # Schema validation failure raises PoisonMessageError
    invalid_schema_body = json.dumps({
        "event_id": str(id1),
        "device_id": 1,
        "observed_at": dt1.isoformat(),
        "temperature_c": 25.0,
        "pressure_bar": 10.0,
        "power_w": -1.0,
        "frequency_hz": 50.0,
        "status": 0,
    }).encode("utf-8")
    with pytest.raises(PoisonMessageError) as exc_info:
        parse_telemetry_message(invalid_schema_body)
    assert isinstance(exc_info.value.__cause__, ValidationError)
