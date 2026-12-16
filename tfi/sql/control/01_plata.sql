-- Filas de los ultimos 5 minutos en plata: cantidad, duplicados y latencia.
-- 'duplicados' tiene que dar 0. Si no devuelve filas, el pipeline esta apagado.
SELECT
  ride_status,
  COUNT(*) AS filas,
  COUNT(*) - COUNT(DISTINCT CONCAT(ride_id, '|', CAST(point_idx AS STRING))) AS duplicados,
  MIN(evento_ts) AS primer_evento,
  MAX(evento_ts) AS ultimo_evento,
  APPROX_QUANTILES(TIMESTAMP_DIFF(ingreso_ts, evento_ts, MILLISECOND), 100)[OFFSET(50)] AS latencia_p50_ms,
  APPROX_QUANTILES(TIMESTAMP_DIFF(ingreso_ts, evento_ts, MILLISECOND), 100)[OFFSET(95)] AS latencia_p95_ms
FROM taxi_plata.eventos_viaje
WHERE ingreso_ts >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 5 MINUTE)
GROUP BY ride_status;
