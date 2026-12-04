CREATE TABLE IF NOT EXISTS raw_telemetry (
    event_id UUID PRIMARY KEY,
    device_id INT NOT NULL,
    observed_at TIMESTAMPTZ NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    temperature_c DOUBLE PRECISION NOT NULL,
    pressure_bar DOUBLE PRECISION NOT NULL,
    power_w DOUBLE PRECISION NOT NULL,
    frequency_hz DOUBLE PRECISION NOT NULL,
    status SMALLINT NOT NULL,
    CONSTRAINT uq_raw_device_observed UNIQUE (device_id, observed_at)
);

CREATE INDEX IF NOT EXISTS idx_raw_device_observed
    ON raw_telemetry (device_id, observed_at DESC);

CREATE INDEX IF NOT EXISTS idx_raw_ingested
    ON raw_telemetry (ingested_at);

CREATE TABLE IF NOT EXISTS rolling_minute_aggregates (
    device_id INT NOT NULL,
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    sample_count INT NOT NULL,
    warning_count INT NOT NULL,
    power_avg_w DOUBLE PRECISION NOT NULL,
    power_min_w DOUBLE PRECISION NOT NULL,
    power_max_w DOUBLE PRECISION NOT NULL,
    power_std_w DOUBLE PRECISION NOT NULL,
    frequency_avg_hz DOUBLE PRECISION NOT NULL,
    frequency_min_hz DOUBLE PRECISION NOT NULL,
    frequency_max_hz DOUBLE PRECISION NOT NULL,
    frequency_max_dev_hz DOUBLE PRECISION NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (device_id, window_end)
);

CREATE TABLE IF NOT EXISTS hourly_telemetry_agg (
    device_id INT NOT NULL,
    bucket_start TIMESTAMPTZ NOT NULL,
    sample_count INT NOT NULL,
    warning_count INT NOT NULL,
    power_avg_w DOUBLE PRECISION NOT NULL,
    power_min_w DOUBLE PRECISION NOT NULL,
    power_max_w DOUBLE PRECISION NOT NULL,
    power_std_w DOUBLE PRECISION NOT NULL,
    frequency_avg_hz DOUBLE PRECISION NOT NULL,
    frequency_min_hz DOUBLE PRECISION NOT NULL,
    frequency_max_hz DOUBLE PRECISION NOT NULL,
    frequency_max_dev_hz DOUBLE PRECISION NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (device_id, bucket_start)
);

CREATE TABLE IF NOT EXISTS daily_telemetry_agg (
    device_id INT NOT NULL,
    bucket_start TIMESTAMPTZ NOT NULL,
    sample_count INT NOT NULL,
    warning_count INT NOT NULL,
    power_avg_w DOUBLE PRECISION NOT NULL,
    power_min_w DOUBLE PRECISION NOT NULL,
    power_max_w DOUBLE PRECISION NOT NULL,
    power_std_w DOUBLE PRECISION NOT NULL,
    frequency_avg_hz DOUBLE PRECISION NOT NULL,
    frequency_min_hz DOUBLE PRECISION NOT NULL,
    frequency_max_hz DOUBLE PRECISION NOT NULL,
    frequency_max_dev_hz DOUBLE PRECISION NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (device_id, bucket_start)
);

CREATE TABLE IF NOT EXISTS elt_watermarks (
    job_name TEXT PRIMARY KEY,
    last_ingested_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

INSERT INTO elt_watermarks (job_name, last_ingested_at)
VALUES ('hourly_daily_elt', '1970-01-01T00:00:00Z')
ON CONFLICT (job_name) DO NOTHING;

CREATE OR REPLACE VIEW v_hourly_telemetry AS
SELECT
    device_id,
    bucket_start,
    sample_count,
    warning_count,
    power_avg_w,
    power_min_w,
    power_max_w,
    power_std_w,
    frequency_avg_hz,
    frequency_min_hz,
    frequency_max_hz,
    frequency_max_dev_hz,
    updated_at
FROM hourly_telemetry_agg
ORDER BY bucket_start DESC, device_id;

CREATE OR REPLACE VIEW v_daily_telemetry AS
SELECT
    device_id,
    bucket_start,
    sample_count,
    warning_count,
    power_avg_w,
    power_min_w,
    power_max_w,
    power_std_w,
    frequency_avg_hz,
    frequency_min_hz,
    frequency_max_hz,
    frequency_max_dev_hz,
    updated_at
FROM daily_telemetry_agg
ORDER BY bucket_start DESC, device_id;
