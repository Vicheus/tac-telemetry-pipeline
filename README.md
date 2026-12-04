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

## Assumptions & Key Decisions

1. **UTC Timestamping & Deterministic `event_id` at Poller:**
   Modbus registers carry no native timestamp, so `poller` stamps UTC `observed_at` immediately upon read and derives deterministic `event_id = uuid5(device_id, observed_at)` rather than random `uuid4()`. Publish retries, DLQ replays, and post-outage dumps of the same physical reading always carry the exact same ID across Postgres, RAM, and Parquet. *(Caveat: if one edge device later emits multiple distinct stream types at the same timestamp—e.g., `meter` vs. `solar` vs. `bess`—add `stream_type` / `asset_type` to the `uuid5` seed.)*
2. **PostgreSQL 16 Instead of TimescaleDB:**
   Chosen to match the brief (`Docker, python, postgres`, *"Keep it simple"*) with zero extension setup. Migrating to TimescaleDB in production requires minimal changes: swap the image, include the partitioning column in the primary key (`PRIMARY KEY (event_id, observed_at)` as required by hypertables), call `create_hypertable('raw_telemetry', 'observed_at')`, and enable compression, retention policies, and Continuous Aggregates.
3. **Rolling Per-Minute Aggregate Interpretation & Usage (`Task 2a`):**
   Interpreted *"process the data stream for rolling per-minute aggregates"* as a live **event-time 60s sliding window (10s step)** over `power_w` and `frequency_hz` (+ `sample_count` and `warning_count`) persisted to `rolling_minute_aggregates`. At 1 device / 1 Hz, raw SQL is fast enough; we materialize this table in the stream to drive headless 24/7 threshold alerting (even when no dashboard is open) and keep 10-second live operator dashboard reads (shown in Grafana) flat as asset count and sampling rate grow.
4. **Multi-Writer MVCC Watermark Concurrency Edge Case (Out of Scope Here):**
   `elt-worker` tracks `raw_telemetry.ingested_at` (`DEFAULT NOW()` = Postgres transaction start time). With the single sequential `raw-db-worker` here, commits stay ordered and nothing is missed; with `N` concurrent DB writers, a slower transaction could commit an earlier `ingested_at` after the watermark passes it. Left out of scope for this single-writer setup; the production fix is a 1-line idempotent lookback overlap (`WHERE ingested_at > last_ingested_at - INTERVAL '10 seconds'`).
5. **Broken / Malformed Edge Events:**
   `mock-modbus-sim` generates valid readings only (`status = 1` is a normal 2% warning event, not an error). For real edge faults: TCP/Modbus read errors trigger reconnect in `poller`; short reads (`len != 5`), impossible physical values (`0 Hz`, `655.35 Hz`), naive timestamps, or malformed JSON fail Pydantic validation and route via `basic_nack(requeue=False)` → `q.telemetry.dlq` (demoed via `scripts/inject_bad_event.py`).
6. **Stateless vs. Stateful Scaling & Write Batching:**
   `raw-db-worker` is stateless (`N` competing replicas scale freely; at 250+ msg/s in production, switch single-row `INSERT` to micro-batched `COPY` / `executemany`). `rolling-agg-worker` holds per-device window state in RAM, so scaling beyond 1 replica requires partitioning/routing messages by `device_id`.
7. **Two-Tier Late-Arrival Horizon:**
   Short out-of-order bursts (`≤120s` behind event-time watermark) self-heal inside `rolling_minute_aggregates` via in-memory recompute + `UPSERT`. Longer edge outages (hours/days) skip live stream RAM and are automatically reconciled in `v_hourly_telemetry` / `v_daily_telemetry` by dirty-bucket SQL ELT.
8. **Intentional Local Simplifications (Production Scope):**
   `q.telemetry.dlq` stays undrained locally for direct inspection in the RabbitMQ UI (production drains to Quarantine Parquet / GCS); `parquet-worker` provides **at-least-once** durability via post-rename ACK (downstream lake queries deduplicate on `event_id`); local dev credentials/plaintext transport assume Docker isolation (production uses VPN/mTLS + Secret Manager).

---

## Architecture & Implementation Details

### 1. Keeping `mock-modbus-sim` Unmodified
`mock_events_modbus.py` hardcodes `HOST = "127.0.0.1"` and spawns a demo print-client inside `main()`. Rather than forking or editing upstream code, the `Dockerfile` clones `rajat-bhardwaj/mock-modbus-sim` untouched into `/opt/mock-modbus-sim` and `docker-compose.yml` invokes `create_device()` + `StartTcpServer(..., address=("0.0.0.0", 5020))` directly so other containers can poll port `5020`.

### 2. RabbitMQ with 3-Queue Fan-Out (`telemetry.raw`)
Instead of a single monolithic consumer writing to every sink, `telemetry.raw` fans out persistent JSON (`delivery_mode=2`) to three independent durable queues (`q.telemetry.raw_db`, `q.telemetry.rolling`, `q.telemetry.parquet`). A Postgres restart or a bug/redeploy in rolling aggregation never blocks Parquet archiving or raw telemetry ingestion, and all workers share one Python image and `models.py` / `mq.py` contract.

### 3. Task 2a Stream Processing vs. Task 2b Dirty-Bucket ELT
- **Stream (`rolling-agg-worker`):** Uses `max(observed_at)` event-time watermarks (immune to queue lag) across `power_w` and `frequency_hz` (`avg`, `min`, `max`, `pstdev`, `max_abs_dev_50hz`), `sample_count`, and `warning_count`, with a bounded `120s + 60s` per-device RAM map. All 5 raw registers remain preserved in `raw_telemetry` and Parquet.
- **ELT (`elt-worker`):** Dual-mode entrypoint (`--once` for `pytest`, Kubernetes `CronJob`, or Dagster `@asset`; `--interval 60` for Docker Compose). Guarded by `pg_try_advisory_xact_lock`, each run finds only dirty UTC `(device_id, hour)` and `(device_id, day)` buckets touched since `last_ingested_at`, recomputes exact stats, and `UPSERT`s `hourly_telemetry_agg` and `daily_telemetry_agg` (exposed via `v_hourly_telemetry` and `v_daily_telemetry`).

### 4. DLQ vs. Transient Infrastructure Retries
RabbitMQ does not have native exponential backoff for unacked messages (`basic_nack(..., requeue=True)` redelivers immediately in a tight loop). We separate failure classes explicitly:
- **Poison payloads** → immediate `basic_nack(requeue=False)` → `telemetry.dlx` → `q.telemetry.dlq` with `x-first-death-queue` metadata.
- **Transient DB outages** (`OperationalError`, `InterfaceError`) → consumer holds the unacked message and retries with in-process exponential backoff (`1s → 2s → 4s → max 15s`), preventing false DLQ pollution during brief DB restarts.
- **Production DLQ archival:** A dedicated DLQ archiver drains `q.telemetry.dlq` into separate Quarantine Parquet / GCS files (`archived_at_utc`, `source_queue`, `death_reason`, raw `payload` bytes) so bad-message bursts cannot trigger broker memory/disk alarms.
- *(Note on fan-out DLQ counts: publishing 1 poison message to fan-out `telemetry.raw` delivers it to all 3 worker queues, so all 3 reject it into `q.telemetry.dlq` tagged by `x-first-death-queue`.)*

### 5. Datetime, Idempotency, Parquet & Structured Logging
- **Dual UTC timestamps:** `observed_at` (edge read) and `ingested_at` (DB/Parquet write). Naive datetimes are rejected by Pydantic. Postgres stores `TIMESTAMPTZ` with `date_trunc(..., observed_at, 'UTC')`; Parquet uses `timestamp[us, tz=UTC]` under `date=YYYY-MM-DD/hour=HH/`.
- **Idempotency:** `raw_telemetry` uses `INSERT ... ON CONFLICT DO NOTHING`; `rolling_minute_aggregates` and `elt-worker` use `ON CONFLICT DO UPDATE`; `parquet-worker` micro-batches (`60` events or `30s`, plus `SIGTERM` flush) using atomic `.tmp` → `os.replace` writes and calls `basic_ack` only after rename succeeds (within-batch `event_id` dedup; at-least-once across files).
- **Logging:** Single-line JSON logs to `stdout` (`timestamp_utc`, `level`, `service`, `event`, `device_id`, `event_id`, `duration_ms`, `error`).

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
