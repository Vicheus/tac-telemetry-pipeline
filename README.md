# Real-Time Telemetry Data Pipeline (Modbus → RabbitMQ → PostgreSQL & Parquet)

Containerized Python telemetry pipeline built for the **TheAlgoCave / O-zone** Data Engineering assignment. It ingests 1 Hz register readings from [`rajat-bhardwaj/mock-modbus-sim`](https://github.com/rajat-bhardwaj/mock-modbus-sim) (kept **100% unmodified**), distributes them via a **3-queue RabbitMQ fan-out topology** with native Dead-Letter Queue (DLQ) routing, computes **60-second sliding-window stream aggregates**, persists raw events to **PostgreSQL** and **Hive-partitioned Parquet**, and runs **dirty-bucket incremental ELT** for UTC hourly and daily views.

---

## Architecture Overview

```mermaid
flowchart LR
    subgraph Edge["1. Edge and Simulator Layer"]
        SIM["modbus-sim (Unmodified PyModbus TCP :5020, 1 Hz)"]
        POLL["poller (Decode 5 regs + UTC observed_at + event_id)"]
        SIM -->|"Poll 1 Hz"| POLL
    end

    subgraph Broker["2. RabbitMQ (:5672 / UI :15672)"]
        EX["Fanout Exchange: telemetry.raw"]
        Q_RAW["Queue: q.telemetry.raw_db"]
        Q_ROLL["Queue: q.telemetry.rolling"]
        Q_PQ["Queue: q.telemetry.parquet"]
        DLX["DLX: telemetry.dlx"]
        DLQ["DLQ: q.telemetry.dlq"]
        EX --> Q_RAW
        EX --> Q_ROLL
        EX --> Q_PQ
        Q_RAW -.->|"nack requeue=False"| DLX
        Q_ROLL -.->|"nack requeue=False"| DLX
        Q_PQ -.->|"nack requeue=False"| DLX
        DLX --> DLQ
    end

    POLL -->|"Persistent JSON"| EX

    subgraph Workers["3. Stream Workers (Shared Python Image)"]
        W_RAW["raw-db-worker (Stateless: Validate + INSERT)"]
        W_ROLL["rolling-agg-worker (Stateful: 60s window, 10s step)"]
        W_PQ["parquet-worker (Micro-batch: 60 msgs or 30s -> ACK)"]
    end

    Q_RAW --> W_RAW
    Q_ROLL --> W_ROLL
    Q_PQ --> W_PQ

    subgraph Storage["4. Storage Layer"]
        subgraph PG["PostgreSQL 16"]
            T_RAW[("raw_telemetry")]
            T_1M[("rolling_minute_aggregates")]
            T_WM[("elt_watermarks")]
            T_HR[("hourly_telemetry_agg + v_hourly_telemetry")]
            T_DY[("daily_telemetry_agg + v_daily_telemetry")]
        end
        PQ[("Parquet Lake: date=YYYY-MM-DD/hour=HH/*.parquet")]
    end

    W_RAW -->|"ON CONFLICT DO NOTHING"| T_RAW
    W_ROLL -->|"ON CONFLICT DO UPDATE"| T_1M
    W_PQ -->|"Atomic temp -> rename"| PQ

    subgraph BatchELT["5. Scheduled Incremental ELT"]
        ELT["elt-worker (--once CLI / --interval 60s + Advisory Lock)"]
    end

    T_RAW -->|"ingested_at > watermark"| ELT
    T_WM <-->|"Atomic read/update"| ELT
    ELT -->|"UPSERT dirty UTC hours"| T_HR
    ELT -->|"UPSERT dirty UTC days"| T_DY
```

---

## Design Decisions & Rationale

### 1. Keeping `mock-modbus-sim` Unmodified
`mock_events_modbus.py` hardcodes `HOST = "127.0.0.1"` and spawns a demo print-client inside `main()`. Rather than forking or editing upstream code, the `Dockerfile` clones `rajat-bhardwaj/mock-modbus-sim` untouched into `/opt/mock-modbus-sim` and `docker-compose.yml` invokes `create_device()` + `StartTcpServer(..., address=("0.0.0.0", 5020))` directly so other containers can poll port `5020`.

### 2. RabbitMQ with 3-Queue Fan-Out (`telemetry.raw`)
Instead of a single monolithic consumer writing to every sink:
- **Stateless vs. Stateful Isolation:** `raw-db-worker` is stateless and can scale horizontally (`N` competing consumers on `q.telemetry.raw_db`), whereas `rolling-agg-worker` maintains per-device in-memory window state (scaling it round-robin on a shared queue would split samples across replicas).
- **Blast-Radius Isolation:** A Postgres restart or a bug/redeploy in rolling aggregation never blocks Parquet archiving or raw telemetry ingestion.
- **Shared Image:** All Python workers and the poller share one small image and `models.py` / `mq.py` contract.

### 3. Selected Inputs & Task 2a Rolling Window (`rolling-agg-worker`)
- **Chosen inputs:** `power_w` and `frequency_hz` (plus `sample_count` and `warning_count` where `status == 1`). In energy/BESS operations, active power and grid frequency deviation from `50.0 Hz` are the primary operational and imbalance-penalty signals. All 5 raw registers (`temperature_c`, `pressure_bar`, `power_w`, `frequency_hz`, `status`) are persisted intact in `raw_telemetry` and Parquet.
- **Sliding 60s window, 10s step (event-time driven):** Uses `max(observed_at)` rather than wall-clock `datetime.now()`, making windowing immune to queue lag and 100% deterministic in tests.
- **120s out-of-order self-healing:** Keeps a bounded per-device RAM buffer (`120s + 60s`) keyed by `event_id`. Duplicate IDs are ignored; out-of-order bursts arriving within `120s` recompute affected 10s snapshots and `UPSERT` (`ON CONFLICT (device_id, window_end) DO UPDATE`) into `rolling_minute_aggregates`.
- **Why materialize `rolling_minute_aggregates`?** For 1 device at 1 Hz, raw SQL is already fast; we materialize rolling minute stats in the stream to support continuous threshold alerting independent of dashboard polling, keep 10-second live app reads flat as asset count and sampling rate (e.g. 5 Hz) grow, and allow shorter raw retention in hot Postgres later.

### 4. Task 2b Dirty-Bucket Incremental ELT (`elt-worker`)
- **Dual-mode entrypoint (`pipeline.elt`):** `--once` executes a single atomic pass and exits (ideal for `pytest`, Kubernetes `CronJob`, or Dagster `@asset`), while `--interval 60` runs continuously in Docker Compose so hourly and daily views stay fresh without heavy orchestrator containers.
- **Late-event safety without full-table scans:** Guarded by a Postgres advisory lock (`pg_try_advisory_xact_lock`), each run checks `raw_telemetry WHERE ingested_at > last_ingested_at`, identifies only the touched UTC `(device_id, hour)` and `(device_id, day)` buckets by `observed_at`, recomputes exact stats (`COALESCE(STDDEV_POP(power_w), 0.0)`, `MAX(ABS(frequency_hz - 50.0))`), and `UPSERT`s `hourly_telemetry_agg` and `daily_telemetry_agg` (exposed via `v_hourly_telemetry` and `v_daily_telemetry`). Even a 2-day-old late or replayed event automatically updates its historical hour and day.

### 5. DLQ vs. Transient Infrastructure Retries
RabbitMQ does not have native exponential backoff for unacked messages (`basic_nack(..., requeue=True)` redelivers immediately in a tight loop). We separate failure classes explicitly:
- **Poison payloads** (malformed JSON, naive timestamp without timezone, out-of-bounds physical values such as `frequency_hz = 0.0`) → immediate `basic_nack(requeue=False)` → broker routes via `telemetry.dlx` into `q.telemetry.dlq` with `x-first-death-queue` metadata.
- **Transient DB outages** (`OperationalError`, `InterfaceError`) → consumer holds the unacked message and retries with in-process exponential backoff (`1s → 2s → 4s → max 15s`), preventing false DLQ pollution during brief DB restarts.
- **Production DLQ archival (Quarantine Parquet / GCS):** In this local assignment, `q.telemetry.dlq` is intentionally left undrained so dead-lettered messages and their `x-first-death-queue` headers can be inspected directly in the RabbitMQ Management UI (`:15672`). In production, RabbitMQ should never hold unbounded dead-lettered history — a dedicated DLQ archiver drains `q.telemetry.dlq` into separate Quarantine Parquet / GCS files (`archived_at_utc`, `source_queue`, `death_reason`, and raw `payload` bytes) so bad-message bursts cannot trigger broker memory/disk alarms while keeping failed records SQL-auditable and replayable.
- *(Note on fan-out DLQ counts: publishing 1 poison message to fan-out `telemetry.raw` delivers it to all 3 worker queues, so all 3 reject it into `q.telemetry.dlq` tagged by `x-first-death-queue`.)*

### 6. Datetime Handling, Idempotency & Parquet Semantics
- **Dual UTC timestamps:** `poller` stamps `observed_at` (UTC) immediately on Modbus read; Postgres and Parquet record `ingested_at` (UTC) at write time. Naive datetimes are rejected by Pydantic. Postgres uses `TIMESTAMPTZ` and `date_trunc(..., observed_at, 'UTC')`; Parquet uses `timestamp[us, tz=UTC]` with Hive paths `date=YYYY-MM-DD/hour=HH/`.
- **Idempotency:**
  - `event_id` is deterministic (`uuid5` of `device_id` + UTC `observed_at`).
  - `raw_telemetry`: `INSERT ... ON CONFLICT DO NOTHING` (`PK event_id`, `UNIQUE (device_id, observed_at)`).
  - `rolling_minute_aggregates` & `hourly/daily` ELT: `event_id`-deduped in RAM + `ON CONFLICT DO UPDATE`.
  - **Parquet sink (`parquet-worker`):** Micro-batched (`60` events or `30s`, plus `SIGTERM` flush) using atomic `.tmp` → `os.replace` writes and **`basic_ack` only after rename succeeds**. Because flat Parquet files are immutable, this provides **at-least-once** durability (zero lost events); batch-level `event_id` deduplication removes in-batch duplicates, and downstream lake queries deduplicate across files on `event_id`.

### 7. Structured Logging
All services emit single-line JSON logs to `stdout` (`timestamp_utc`, `level`, `service`, `event`, `device_id`, `event_id`, `duration_ms`, `error`).

---

## Production Mapping to GCP (O-zone)

| Local Assignment Component | GCP Production Equivalent |
|---|---|
| `mock-modbus-sim` + `poller` | Site edge gateway (Modbus TCP + local buffer → MQTT) |
| RabbitMQ fan-out + DLQ | RabbitMQ MQTT bridge → GCP Pub/Sub fan-out + DLQ |
| PostgreSQL 16 | TimescaleDB (`create_hypertable`) + BigQuery |
| Hive-partitioned Parquet (`./data/parquet`) | Google Cloud Storage (GCS) raw archive |
| `elt-worker --once` | Dagster scheduled `@asset` + Great Expectations |
| JSON `stdout` logs | Cloud Logging + Prometheus/Grafana + Slack alerts |

---

## Quickstart & Verification Commands (Docker)

### 1. Start the full stack
```bash
docker compose up --build -d
docker compose ps
```
RabbitMQ Management UI: [http://localhost:15672](http://localhost:15672) (`telemetry` / `telemetry`).
Grafana Dashboards (auto-provisioned, anonymous Viewer enabled): [http://localhost:3000](http://localhost:3000) (admin login: `admin` / `admin`). Visualizes `rolling_minute_aggregates` (10s refresh), `v_hourly_telemetry`, and `v_daily_telemetry`.

### 2. Run all unit & end-to-end integration tests inside Docker
```bash
docker compose exec -T raw-db-worker pytest -v
```

### 3. Live DLQ Demo (without touching `mock-modbus-sim`)
Publishes 3 poison messages (invalid JSON, naive datetime, `frequency_hz=0.0`) to `telemetry.raw` and inspects `q.telemetry.dlq`:
```bash
docker compose exec -T raw-db-worker python scripts/inject_bad_event.py
docker compose exec -T rabbitmq rabbitmqctl list_queues name messages
```

### 4. Inspect PostgreSQL Tables & Views
```bash
docker compose exec -T postgres psql -U telemetry -d telemetry -c "SELECT COUNT(*) AS raw_rows FROM raw_telemetry;"
docker compose exec -T postgres psql -U telemetry -d telemetry -c "SELECT device_id, window_start, window_end, sample_count, warning_count, ROUND(power_avg_w::numeric, 1) AS p_avg, ROUND(frequency_max_dev_hz::numeric, 4) AS f_dev FROM rolling_minute_aggregates ORDER BY window_end DESC LIMIT 5;"
docker compose exec -T elt-worker python -m pipeline.elt --once
docker compose exec -T postgres psql -U telemetry -d telemetry -c "SELECT * FROM v_hourly_telemetry LIMIT 5;"
docker compose exec -T postgres psql -U telemetry -d telemetry -c "SELECT * FROM v_daily_telemetry LIMIT 5;"
```

### 5. Inspect Parquet Partitions
```bash
ls -la data/parquet/
docker compose exec -T parquet-worker python -c "import pathlib, pyarrow.parquet as pq; files = sorted(pathlib.Path('/app/data/parquet').rglob('*.parquet')); print('files:', len(files)); t = pq.read_table(files[0]); print(t.schema); print('rows:', t.num_rows)"
```

### 6. Tear Down
```bash
docker compose down -v
```
