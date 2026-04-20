-- ============================================================
-- schema.sql — Star Schema para Plataforma de Dados Industriais
-- ============================================================
-- Banco: PostgreSQL 15+
-- Schema: industrial
-- ============================================================

CREATE SCHEMA IF NOT EXISTS industrial;
SET search_path TO industrial;

-- ─────────────────────────────────────────────────────────────
-- DIMENSÕES
-- ─────────────────────────────────────────────────────────────

-- dim_equipment: Catálogo de equipamentos da planta
CREATE TABLE IF NOT EXISTS dim_equipment (
    equipment_sk    SERIAL PRIMARY KEY,
    equipment_id    VARCHAR(50) UNIQUE NOT NULL,  -- Natural key (ex: LP-01.REF-001)
    equipment_type  VARCHAR(30) NOT NULL,          -- REFINER, PUMP, MOTOR, ...
    production_line VARCHAR(10) NOT NULL,          -- LP-01..LP-04
    description     VARCHAR(200),
    manufacturer    VARCHAR(100),
    model           VARCHAR(100),
    installation_date DATE,
    nominal_power_kw  NUMERIC(8,2),
    is_active       BOOLEAN DEFAULT TRUE,
    created_at      TIMESTAMP DEFAULT NOW(),
    updated_at      TIMESTAMP DEFAULT NOW()
);

-- dim_date: Dimensão tempo (pré-populada)
CREATE TABLE IF NOT EXISTS dim_date (
    date_sk     INTEGER PRIMARY KEY,              -- YYYYMMDD
    full_date   DATE UNIQUE NOT NULL,
    year        SMALLINT NOT NULL,
    month       SMALLINT NOT NULL,
    day         SMALLINT NOT NULL,
    quarter     SMALLINT NOT NULL,
    week_of_year SMALLINT NOT NULL,
    day_of_week SMALLINT NOT NULL,                -- 1=Sun, 7=Sat
    day_name    VARCHAR(15) NOT NULL,
    month_name  VARCHAR(15) NOT NULL,
    is_weekend  BOOLEAN NOT NULL,
    is_holiday  BOOLEAN DEFAULT FALSE,
    fiscal_month SMALLINT,
    fiscal_year  SMALLINT
);

-- dim_sensor: Tipos de sensores e unidades
CREATE TABLE IF NOT EXISTS dim_sensor (
    sensor_sk      SERIAL PRIMARY KEY,
    sensor_type    VARCHAR(30) UNIQUE NOT NULL,   -- temperatura, vibracao, ...
    unit           VARCHAR(20) NOT NULL,
    description    VARCHAR(200),
    spec_min       NUMERIC(10,4),                 -- Limite inferior global
    spec_max       NUMERIC(10,4),                 -- Limite superior global
    alarm_warning  NUMERIC(10,4),
    alarm_critical NUMERIC(10,4)
);

-- dim_shift: Turnos de produção
CREATE TABLE IF NOT EXISTS dim_shift (
    shift_sk    SERIAL PRIMARY KEY,
    shift_code  CHAR(1) UNIQUE NOT NULL,          -- A, B, C
    shift_name  VARCHAR(20) NOT NULL,
    start_hour  SMALLINT NOT NULL,
    end_hour    SMALLINT NOT NULL
);

INSERT INTO dim_shift (shift_code, shift_name, start_hour, end_hour)
VALUES
    ('A', 'Turno A (Manhã)', 6, 14),
    ('B', 'Turno B (Tarde)', 14, 22),
    ('C', 'Turno C (Noite)', 22, 6)
ON CONFLICT DO NOTHING;

INSERT INTO dim_sensor (sensor_type, unit, spec_min, spec_max, alarm_warning, alarm_critical)
VALUES
    ('temperatura', '°C',    -10,  300, 90,   105),
    ('vibracao',    'mm/s',    0,   50,  8,    12),
    ('pressao',     'bar',     0,   20,  9,    11),
    ('energia',     'kWh',     0,  500, 120,  140),
    ('fluxo',       'm³/h',    0,  500, 280,  300)
ON CONFLICT DO NOTHING;


-- ─────────────────────────────────────────────────────────────
-- FATOS
-- ─────────────────────────────────────────────────────────────

-- fact_sensor_reading: Leituras individuais (granularidade alta)
-- Particionada por data para performance em queries temporais
CREATE TABLE IF NOT EXISTS fact_sensor_reading (
    reading_sk      BIGSERIAL,
    event_id        UUID NOT NULL,
    date_sk         INTEGER REFERENCES dim_date(date_sk),
    equipment_sk    INTEGER REFERENCES dim_equipment(equipment_sk),
    sensor_sk       INTEGER REFERENCES dim_sensor(sensor_sk),
    shift_sk        INTEGER REFERENCES dim_shift(shift_sk),
    timestamp_utc   TIMESTAMP WITH TIME ZONE NOT NULL,
    value           NUMERIC(12,6),
    value_clean     NUMERIC(12,6),
    quality         VARCHAR(15) NOT NULL CHECK (quality IN ('GOOD','UNCERTAIN','BAD')),
    failure_mode    VARCHAR(30),
    is_anomaly      BOOLEAN DEFAULT FALSE,
    anomaly_score   NUMERIC(8,4),
    is_within_spec  BOOLEAN DEFAULT TRUE,
    PRIMARY KEY (reading_sk, timestamp_utc)
) PARTITION BY RANGE (timestamp_utc);

-- Partições mensais (automatizar via script)
CREATE TABLE IF NOT EXISTS fact_sensor_reading_2024_01
    PARTITION OF fact_sensor_reading
    FOR VALUES FROM ('2024-01-01') TO ('2024-02-01');

CREATE TABLE IF NOT EXISTS fact_sensor_reading_2024_02
    PARTITION OF fact_sensor_reading
    FOR VALUES FROM ('2024-02-01') TO ('2024-03-01');

CREATE TABLE IF NOT EXISTS fact_sensor_reading_2025_01
    PARTITION OF fact_sensor_reading
    FOR VALUES FROM ('2025-01-01') TO ('2025-02-01');


-- fact_equipment_daily: KPIs diários por equipamento (tabela Gold principal)
CREATE TABLE IF NOT EXISTS fact_equipment_daily (
    id                  BIGSERIAL PRIMARY KEY,
    date_sk             INTEGER REFERENCES dim_date(date_sk),
    equipment_sk        INTEGER REFERENCES dim_equipment(equipment_sk),
    -- KPIs
    availability        NUMERIC(5,4),         -- 0.0000 a 1.0000
    quality_rate        NUMERIC(5,4),
    oee                 NUMERIC(5,4),
    -- Contagens
    total_readings      INTEGER,
    anomaly_count       INTEGER,
    anomaly_rate        NUMERIC(5,4),
    bad_quality_count   INTEGER,
    offline_count       INTEGER,
    spike_count         INTEGER,
    drift_count         INTEGER,
    -- Metadados
    processed_at        TIMESTAMP DEFAULT NOW(),
    pipeline_version    VARCHAR(20),
    UNIQUE (date_sk, equipment_sk)
);

-- fact_sensor_hourly: Agregações horárias (intermediário)
CREATE TABLE IF NOT EXISTS fact_sensor_hourly (
    id                  BIGSERIAL PRIMARY KEY,
    date_sk             INTEGER REFERENCES dim_date(date_sk),
    equipment_sk        INTEGER REFERENCES dim_equipment(equipment_sk),
    sensor_sk           INTEGER REFERENCES dim_sensor(sensor_sk),
    hour                SMALLINT NOT NULL CHECK (hour BETWEEN 0 AND 23),
    -- Estatísticas
    reading_count       INTEGER,
    value_mean          NUMERIC(12,4),
    value_std           NUMERIC(12,4),
    value_min           NUMERIC(12,4),
    value_max           NUMERIC(12,4),
    value_p25           NUMERIC(12,4),
    value_p50           NUMERIC(12,4),
    value_p75           NUMERIC(12,4),
    value_p95           NUMERIC(12,4),
    anomaly_count       INTEGER,
    within_spec_rate    NUMERIC(5,4),
    processed_at        TIMESTAMP DEFAULT NOW(),
    UNIQUE (date_sk, equipment_sk, sensor_sk, hour)
);


-- ─────────────────────────────────────────────────────────────
-- ÍNDICES ANALÍTICOS
-- ─────────────────────────────────────────────────────────────

CREATE INDEX IF NOT EXISTS idx_fact_sensor_hourly_equip_date
    ON fact_sensor_hourly (equipment_sk, date_sk);

CREATE INDEX IF NOT EXISTS idx_fact_equipment_daily_date
    ON fact_equipment_daily (date_sk);

CREATE INDEX IF NOT EXISTS idx_dim_equipment_line
    ON dim_equipment (production_line);

CREATE INDEX IF NOT EXISTS idx_dim_equipment_type
    ON dim_equipment (equipment_type);


-- ─────────────────────────────────────────────────────────────
-- VIEWS ANALÍTICAS
-- ─────────────────────────────────────────────────────────────

CREATE OR REPLACE VIEW vw_oee_by_line AS
SELECT
    e.production_line,
    d.full_date,
    COUNT(DISTINCT f.equipment_sk) AS equipment_count,
    ROUND(AVG(f.availability) * 100, 2)  AS avg_availability_pct,
    ROUND(AVG(f.quality_rate) * 100, 2)  AS avg_quality_rate_pct,
    ROUND(AVG(f.oee) * 100, 2)           AS avg_oee_pct,
    SUM(f.anomaly_count)                 AS total_anomalies,
    SUM(f.offline_count)                 AS total_offline_events
FROM fact_equipment_daily f
JOIN dim_equipment e ON f.equipment_sk = e.equipment_sk
JOIN dim_date d ON f.date_sk = d.date_sk
GROUP BY e.production_line, d.full_date
ORDER BY d.full_date DESC, e.production_line;


CREATE OR REPLACE VIEW vw_sensor_alerts_today AS
SELECT
    e.equipment_id,
    e.equipment_type,
    e.production_line,
    s.sensor_type,
    s.unit,
    h.value_mean,
    h.value_max,
    s.alarm_warning,
    s.alarm_critical,
    CASE
        WHEN h.value_max >= s.alarm_critical THEN 'CRITICAL'
        WHEN h.value_max >= s.alarm_warning  THEN 'WARNING'
        ELSE 'OK'
    END AS alert_level,
    h.anomaly_count,
    h.within_spec_rate
FROM fact_sensor_hourly h
JOIN dim_equipment e ON h.equipment_sk = e.equipment_sk
JOIN dim_sensor s ON h.sensor_sk = s.sensor_sk
JOIN dim_date d ON h.date_sk = d.date_sk
WHERE d.full_date = CURRENT_DATE
  AND (h.value_max >= s.alarm_warning OR h.anomaly_count > 0)
ORDER BY alert_level DESC, h.anomaly_count DESC;
