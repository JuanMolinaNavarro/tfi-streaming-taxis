-- Latencia de plata minuto a minuto. Sirve para ver si el pipeline se atrasa o se recupera.
SELECT
  TIMESTAMP_TRUNC(ingreso_ts, MINUTE) AS minuto,
  COUNT(*) AS filas,
  ROUND(APPROX_QUANTILES(TIMESTAMP_DIFF(ingreso_ts, evento_ts, MILLISECOND), 100)[OFFSET(50)] / 1000, 1) AS latencia_p50_s,
  ROUND(APPROX_QUANTILES(TIMESTAMP_DIFF(ingreso_ts, evento_ts, MILLISECOND), 100)[OFFSET(95)] / 1000, 1) AS latencia_p95_s
FROM taxi_plata.eventos_viaje
GROUP BY minuto
ORDER BY minuto;
