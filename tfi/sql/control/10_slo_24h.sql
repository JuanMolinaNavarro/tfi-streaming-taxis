-- Cumplimiento de R6 en las ultimas 24 horas: 99 % de los minutos con datos en oro
-- y con el resultado definitivo a menos de 2 minutos. Sirve de evidencia de la
-- corrida continua. El presupuesto de error es el 1 %: 14 minutos por dia.
WITH esperados AS (
  SELECT minuto
  FROM UNNEST(GENERATE_TIMESTAMP_ARRAY(
    TIMESTAMP_SUB(TIMESTAMP_TRUNC(CURRENT_TIMESTAMP(), MINUTE), INTERVAL 24 * 60 + 4 MINUTE),
    -- Los ultimos minutos todavia se estan calculando
    TIMESTAMP_SUB(TIMESTAMP_TRUNC(CURRENT_TIMESTAMP(), MINUTE), INTERVAL 5 MINUTE),
    INTERVAL 1 MINUTE)) AS minuto
)
SELECT
  MIN(e.minuto) AS desde,
  MAX(e.minuto) AS hasta,
  COUNT(*) AS minutos,
  COUNTIF(m.minuto IS NOT NULL) AS con_datos,
  COUNTIF(m.a_tiempo) AS a_tiempo,
  ROUND(100 * COUNTIF(m.a_tiempo) / COUNT(*), 2) AS cumplimiento_pct,
  99 AS objetivo_pct,
  CAST(FLOOR(0.01 * COUNT(*)) AS INT64) AS presupuesto_min,
  COUNTIF(NOT IFNULL(m.a_tiempo, FALSE)) AS consumido_min,
  ROUND(APPROX_QUANTILES(m.retraso_s, 100)[OFFSET(95)], 1) AS retraso_p95_s,
  ROUND(MAX(m.retraso_s), 1) AS retraso_max_s
FROM esperados AS e
LEFT JOIN taxi_calidad.v_minutos AS m USING (minuto);
