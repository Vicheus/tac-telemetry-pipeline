from datetime import datetime, timezone
from uuid import uuid4
import pyarrow.parquet as pq

from pipeline.models import TelemetryEvent
from pipeline.parquet_worker import write_parquet_batch, PARQUET_SCHEMA


def test_write_parquet_batch_hive_and_types(tmp_path):
    dt = datetime(2026, 12, 4, 15, 30, 0, tzinfo=timezone.utc)
    ev_id = uuid4()

    # Create batch with duplicate event_id to test deduplication within batch
    ev1 = TelemetryEvent(
        schema_version=1,
        event_id=ev_id,
        device_id=1,
        observed_at=dt,
        temperature_c=22.5,
        pressure_bar=12.0,
        power_w=1250.0,
        frequency_hz=50.01,
        status=0,
    )
    ev1_dup = TelemetryEvent(
        schema_version=1,
        event_id=ev_id,  # duplicate ID
        device_id=1,
        observed_at=dt,
        temperature_c=22.5,
        pressure_bar=12.0,
        power_w=9999.0,  # should be deduped out
        frequency_hz=50.01,
        status=0,
    )
    ev2 = TelemetryEvent(
        schema_version=1,
        event_id=uuid4(),
        device_id=1,
        observed_at=dt,
        temperature_c=23.0,
        pressure_bar=12.1,
        power_w=1300.0,
        frequency_hz=49.99,
        status=0,
    )

    written_paths = write_parquet_batch([ev1, ev1_dup, ev2], tmp_path)

    # Verify Hive path structure
    assert len(written_paths) == 1
    path = written_paths[0]
    assert "date=2026-12-04" in str(path)
    assert "hour=15" in str(path)
    assert path.name.startswith("part-")
    assert path.suffix == ".parquet"

    # Verify zero .tmp files left in directory
    tmp_files = list(tmp_path.glob("**/*.tmp"))
    assert len(tmp_files) == 0

    # Read back with pyarrow.parquet.read_table
    table = pq.read_table(path)
    
    # Verify deduplication (should have 2 records instead of 3)
    assert table.num_rows == 2

    # Verify observed_at and ingested_at Arrow types are timestamp[us, tz=UTC]
    observed_field = table.schema.field("observed_at")
    ingested_field = table.schema.field("ingested_at")

    assert observed_field.type == PARQUET_SCHEMA.field("observed_at").type
    assert ingested_field.type == PARQUET_SCHEMA.field("ingested_at").type
    assert str(observed_field.type) == "timestamp[us, tz=UTC]"
    assert str(ingested_field.type) == "timestamp[us, tz=UTC]"
