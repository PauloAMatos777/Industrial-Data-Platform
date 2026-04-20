-- ============================================================
-- queries.sql — Queries Analíticas para a Plataforma Industrial
-- ============================================================
-- Exemplos de queries relevantes para times de operações,
-- manutenção preditiva e gestão de produção.
-- ============================================================

SET search_path TO industrial;

-- ─────────────────────────────────────────────────────────────
-- Q1: OEE dos últimos 30 dias por linha de produção
-- ─────────────────────────────────────────────────────────────
SELECT
    production_line,
    ROUND(AVG(avg_oee_pct), 2)          AS oee_30d_avg,
    ROUND(MIN(avg_oee_pct), 2)          AS oee_worst_day,
    ROUND(MAX(avg_oee_pct), 2)          AS oee_best_day,
    SUM(total_anomalies)                AS total_anomalies_30d,
    SUM(total_offline_events)           AS total_offline_30d
FROM vw_oee_by_line
WHERE full_date >= CURRENT_DATE - INTERVAL '30 days'
GROUP BY production_line
ORDER BY oee_30d_avg DESC;


-- ─────────────────────────────────────────────────────────────
-- Q2: Equipamentos com maior taxa de anomalias (ranking)
-- Útil para priorização de manutenção preditiva
-- ─────────────────────────────────────────────────────────────
SELECT
    e.equipment_id,
    e.equipment_type,
    e.production_line,
    COUNT(*) AS days_analyzed,
    SUM(f.total_readings)               AS total_readings,
    SUM(f.anomaly_count)                AS total_anomalies,
    ROUND(AVG(f.anomaly_rate) * 100, 2) AS avg_anomaly_rate_pct,
    ROUND(AVG(f.oee) * 100, 2)          AS avg_oee_pct,
    MAX(d.full_date)                    AS last_seen
FROM fact_equipment_daily f
JOIN dim_equipment e ON f.equipment_sk = e.equipment_sk
JOIN dim_date d ON f.date_sk = d.date_sk
WHERE d.full_date >= CURRENT_DATE - INTERVAL '7 days'
  AND e.is_active = TRUE
GROUP BY e.equipment_id, e.equipment_type, e.production_line
HAVING SUM(f.anomaly_count) > 0
ORDER BY avg_anomaly_rate_pct DESC
LIMIT 20;


-- ─────────────────────────────────────────────────────────────
-- Q3: Temperatura média por hora (perfil circadiano) — Refiners
-- Revela padrões de aquecimento e resfriamento ao longo do dia
-- ─────────────────────────────────────────────────────────────
SELECT
    h.hour,
    e.production_line,
    ROUND(AVG(h.value_mean), 2)    AS avg_temp_c,
    ROUND(AVG(h.value_max), 2)     AS avg_max_temp_c,
    ROUND(AVG(h.anomaly_count), 2) AS avg_anomalies_per_hour
FROM fact_sensor_hourly h
JOIN dim_equipment e ON h.equipment_sk = e.equipment_sk
JOIN dim_sensor s ON h.sensor_sk = s.sensor_sk
JOIN dim_date d ON h.date_sk = d.date_sk
WHERE s.sensor_type = 'temperatura'
  AND e.equipment_type = 'REFINER'
  AND d.full_date >= CURRENT_DATE - INTERVAL '14 days'
GROUP BY h.hour, e.production_line
ORDER BY e.production_line, h.hour;


-- ─────────────────────────────────────────────────────────────
-- Q4: Alertas ativos agora (para dashboard em tempo real)
-- ─────────────────────────────────────────────────────────────
SELECT
    equipment_id,
    equipment_type,
    production_line,
    sensor_type,
    unit,
    ROUND(value_mean::NUMERIC, 2)   AS current_mean,
    ROUND(value_max::NUMERIC, 2)    AS peak_value,
    alarm_warning,
    alarm_critical,
    alert_level,
    anomaly_count,
    ROUND(within_spec_rate * 100, 1) AS within_spec_pct
FROM vw_sensor_alerts_today
ORDER BY
    CASE alert_level WHEN 'CRITICAL' THEN 1 WHEN 'WARNING' THEN 2 ELSE 3 END,
    anomaly_count DESC;


-- ─────────────────────────────────────────────────────────────
-- Q5: Análise de turno — qual turno tem mais problemas?
-- ─────────────────────────────────────────────────────────────
WITH shift_readings AS (
    SELECT
        sh.shift_name,
        COUNT(*) AS total_readings,
        SUM(CASE WHEN r.is_anomaly THEN 1 ELSE 0 END) AS anomaly_count,
        SUM(CASE WHEN r.quality = 'BAD' THEN 1 ELSE 0 END) AS bad_count,
        AVG(CASE WHEN r.quality = 'GOOD' THEN 1.0 ELSE 0.0 END) AS good_rate
    FROM fact_sensor_reading r
    JOIN dim_shift sh ON r.shift_sk = sh.shift_sk
    JOIN dim_date d ON r.date_sk = d.date_sk
    WHERE d.full_date >= CURRENT_DATE - INTERVAL '30 days'
    GROUP BY sh.shift_name
)
SELECT
    shift_name,
    total_readings,
    anomaly_count,
    bad_count,
    ROUND(good_rate * 100, 2)              AS good_rate_pct,
    ROUND(anomaly_count::NUMERIC / NULLIF(total_readings, 0) * 100, 3) AS anomaly_rate_pct
FROM shift_readings
ORDER BY anomaly_rate_pct DESC;


-- ─────────────────────────────────────────────────────────────
-- Q6: Tendência semanal de vibração — detecção precoce de falha
-- Equipamentos com aumento consistente de vibração nos últimos 7 dias
-- ─────────────────────────────────────────────────────────────
WITH daily_vibration AS (
    SELECT
        e.equipment_id,
        e.equipment_type,
        e.production_line,
        d.full_date,
        AVG(h.value_mean) AS daily_avg_vibration,
        -- Slope via regressão linear simples (aproximação)
        REGR_SLOPE(h.value_mean, EXTRACT(EPOCH FROM d.full_date::timestamp))
            OVER (PARTITION BY e.equipment_id ORDER BY d.full_date
                  ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) AS vibration_trend
    FROM fact_sensor_hourly h
    JOIN dim_equipment e ON h.equipment_sk = e.equipment_sk
    JOIN dim_sensor s ON h.sensor_sk = s.sensor_sk
    JOIN dim_date d ON h.date_sk = d.date_sk
    WHERE s.sensor_type = 'vibracao'
      AND d.full_date >= CURRENT_DATE - INTERVAL '7 days'
    GROUP BY e.equipment_id, e.equipment_type, e.production_line, d.full_date
)
SELECT DISTINCT ON (equipment_id)
    equipment_id,
    equipment_type,
    production_line,
    daily_avg_vibration,
    vibration_trend,
    CASE
        WHEN vibration_trend > 0.001 THEN '⚠️ Tendência de AUMENTO'
        WHEN vibration_trend < -0.001 THEN '✅ Tendência de REDUÇÃO'
        ELSE '➡️ Estável'
    END AS trend_status
FROM daily_vibration
WHERE vibration_trend IS NOT NULL
ORDER BY equipment_id, full_date DESC;


-- ─────────────────────────────────────────────────────────────
-- Q7: Consumo energético por linha — eficiência energética
-- ─────────────────────────────────────────────────────────────
SELECT
    e.production_line,
    d.month_name,
    d.year,
    ROUND(SUM(h.value_mean * h.reading_count)::NUMERIC, 0) AS total_energy_kwh,
    ROUND(AVG(h.value_mean), 2)                             AS avg_power_kw,
    ROUND(MAX(h.value_max), 2)                              AS peak_power_kw,
    COUNT(DISTINCT e.equipment_id)                          AS active_equipment
FROM fact_sensor_hourly h
JOIN dim_equipment e ON h.equipment_sk = e.equipment_sk
JOIN dim_sensor s ON h.sensor_sk = s.sensor_sk
JOIN dim_date d ON h.date_sk = d.date_sk
WHERE s.sensor_type = 'energia'
GROUP BY e.production_line, d.month_name, d.year, d.month
ORDER BY d.year DESC, d.month DESC, e.production_line;


-- ─────────────────────────────────────────────────────────────
-- Q8: Data freshness — monitoramento da pipeline
-- Verifica quando cada fonte de dados foi atualizada pela última vez
-- ─────────────────────────────────────────────────────────────
SELECT
    'fact_sensor_hourly'   AS table_name,
    MAX(processed_at)      AS last_updated,
    EXTRACT(EPOCH FROM (NOW() - MAX(processed_at))) / 3600 AS hours_since_update
FROM fact_sensor_hourly
UNION ALL
SELECT
    'fact_equipment_daily',
    MAX(processed_at),
    EXTRACT(EPOCH FROM (NOW() - MAX(processed_at))) / 3600
FROM fact_equipment_daily
ORDER BY hours_since_update DESC;
