-- =========================================================================
-- Time-Windowed Cloud Data Platform - Supabase PostgreSQL DDL
-- =========================================================================

-- 1. Tabel Audit Eksekusi Pipeline
CREATE TABLE IF NOT EXISTS pipeline_run_audit (
    run_id                   UUID PRIMARY KEY,
    window_start_utc         TIMESTAMPTZ NOT NULL,
    window_end_utc           TIMESTAMPTZ NOT NULL,
    raw_count                INTEGER NOT NULL DEFAULT 0,
    duplicate_overlap_count  INTEGER NOT NULL DEFAULT 0,
    clean_count              INTEGER NOT NULL DEFAULT 0,
    rejected_count           INTEGER NOT NULL DEFAULT 0,
    rejection_breakdown      JSONB NOT NULL DEFAULT '{}'::jsonb,
    execution_duration_sec   DOUBLE PRECISION,
    status                   TEXT NOT NULL CHECK (status IN ('RUNNING', 'SUCCESS', 'FAILED')),
    error_message            TEXT,
    started_at_utc           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at_utc          TIMESTAMPTZ
);

-- 2. Tabel Fakta Utama (Event-Level)
CREATE TABLE IF NOT EXISTS earthquake_events (
    event_id          TEXT PRIMARY KEY,
    run_id            UUID REFERENCES pipeline_run_audit(run_id) ON DELETE SET NULL,
    event_time_utc    TIMESTAMPTZ NOT NULL,
    updated_at_utc    TIMESTAMPTZ,
    event_date_utc    DATE NOT NULL,
    event_hour_utc    SMALLINT NOT NULL CHECK (event_hour_utc BETWEEN 0 AND 23),
    day_of_week_utc   TEXT NOT NULL,
    latitude          DOUBLE PRECISION NOT NULL CHECK (latitude BETWEEN -90 AND 90),
    longitude         DOUBLE PRECISION NOT NULL CHECK (longitude BETWEEN -180 AND 180),
    depth_km          DOUBLE PRECISION NOT NULL CHECK (depth_km >= 0),
    magnitude         DOUBLE PRECISION NOT NULL CHECK (magnitude >= 0),
    mag_type          TEXT,
    magnitude_tier    TEXT NOT NULL CHECK (magnitude_tier IN ('Minor', 'Light', 'Moderate', 'Strong')),
    depth_zone        TEXT NOT NULL CHECK (depth_zone IN ('Shallow', 'Intermediate', 'Deep')),
    place_raw         TEXT,
    region_country    TEXT NOT NULL,
    event_type        TEXT NOT NULL DEFAULT 'earthquake',
    tsunami_flag      SMALLINT NOT NULL DEFAULT 0 CHECK (tsunami_flag IN (0, 1)),
    alert_level       TEXT,
    significance      INTEGER,
    status_review     TEXT,
    source_url        TEXT,
    ingested_at_utc   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Index untuk mempercepat filter UTC, wilayah, magnitudo, kedalaman & risiko
CREATE INDEX IF NOT EXISTS idx_eq_time_utc   ON earthquake_events (event_time_utc);
CREATE INDEX IF NOT EXISTS idx_eq_date_hour  ON earthquake_events (event_date_utc, event_hour_utc);
CREATE INDEX IF NOT EXISTS idx_eq_region     ON earthquake_events (region_country);
CREATE INDEX IF NOT EXISTS idx_eq_mag_depth  ON earthquake_events (magnitude_tier, depth_zone);
CREATE INDEX IF NOT EXISTS idx_eq_risk       ON earthquake_events (tsunami_flag, alert_level, event_type);

-- 3. Tabel Karantina (Rekaman yang Gagal Quality Gate)
CREATE TABLE IF NOT EXISTS earthquake_quarantine (
    quarantine_id     BIGSERIAL PRIMARY KEY,
    run_id            UUID NOT NULL REFERENCES pipeline_run_audit(run_id) ON DELETE CASCADE,
    raw_event_id      TEXT,
    event_time_utc    TIMESTAMPTZ,
    latitude          DOUBLE PRECISION,
    longitude         DOUBLE PRECISION,
    magnitude         DOUBLE PRECISION,
    depth_km          DOUBLE PRECISION,
    place_raw         TEXT,
    rejection_reason  TEXT NOT NULL,
    raw_payload       JSONB,
    quarantined_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_quarantine_run ON earthquake_quarantine (run_id);

-- 4. Tabel Agregasi Multi-Dimensi
CREATE TABLE IF NOT EXISTS agg_magnitude_summary (
    magnitude_tier    TEXT PRIMARY KEY,
    event_count       INTEGER NOT NULL,
    avg_magnitude     DOUBLE PRECISION,
    max_magnitude     DOUBLE PRECISION,
    avg_depth_km      DOUBLE PRECISION,
    tsunami_count     INTEGER NOT NULL DEFAULT 0,
    refreshed_at_utc  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS agg_depth_summary (
    depth_zone        TEXT PRIMARY KEY,
    event_count       INTEGER NOT NULL,
    avg_magnitude     DOUBLE PRECISION,
    max_magnitude     DOUBLE PRECISION,
    avg_depth_km      DOUBLE PRECISION,
    tsunami_count     INTEGER NOT NULL DEFAULT 0,
    refreshed_at_utc  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS agg_utc_daily_trend (
    event_date_utc    DATE PRIMARY KEY,
    event_count       INTEGER NOT NULL,
    avg_magnitude     DOUBLE PRECISION,
    max_magnitude     DOUBLE PRECISION,
    tsunami_count     INTEGER NOT NULL DEFAULT 0,
    refreshed_at_utc  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS agg_utc_hourly_trend (
    event_date_utc    DATE NOT NULL,
    event_hour_utc    SMALLINT NOT NULL CHECK (event_hour_utc BETWEEN 0 AND 23),
    event_count       INTEGER NOT NULL,
    avg_magnitude     DOUBLE PRECISION,
    max_magnitude     DOUBLE PRECISION,
    refreshed_at_utc  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (event_date_utc, event_hour_utc)
);

CREATE TABLE IF NOT EXISTS agg_region_summary (
    region_country    TEXT PRIMARY KEY,
    event_count       INTEGER NOT NULL,
    avg_magnitude     DOUBLE PRECISION,
    max_magnitude     DOUBLE PRECISION,
    avg_depth_km      DOUBLE PRECISION,
    tsunami_count     INTEGER NOT NULL DEFAULT 0,
    high_alert_count  INTEGER NOT NULL DEFAULT 0,
    refreshed_at_utc  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);