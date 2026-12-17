-- Cumplimiento de R1 y R2 en los ultimos 30 minutos.
-- R1: los adelantos, menos de 30 s desde el evento mas reciente.
-- R2: el definitivo, menos de 120 s desde que termino el minuto.
WITH demoras AS (
  SELECT
    IF(disparo = 'adelanto', 'R1 adelanto', 'R2 definitivo') AS requerimiento,
    IF(disparo = 'adelanto', 30, 120) AS limite_s,
    TIMESTAMP_DIFF(
      procesado_ts,
      IF(disparo = 'adelanto', ultimo_evento_ts, TIMESTAMP_ADD(ventana_inicio, INTERVAL 1 MINUTE)),
      MILLISECOND) / 1000 AS demora_s
  FROM taxi_oro.metricas_minuto
  WHERE disparo IN ('adelanto', 'a_tiempo')
    AND procesado_ts >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 30 MINUTE)
)
SELECT
  requerimiento,
  limite_s,
  COUNT(*) AS filas,
  ROUND(APPROX_QUANTILES(demora_s, 100)[OFFSET(50)], 1) AS p50_s,
  ROUND(APPROX_QUANTILES(demora_s, 100)[OFFSET(95)], 1) AS p95_s,
  ROUND(MAX(demora_s), 1) AS maximo_s,
  ROUND(100 * COUNTIF(demora_s < limite_s) / COUNT(*), 1) AS cumple_pct
FROM demoras
GROUP BY requerimiento, limite_s
ORDER BY requerimiento;
