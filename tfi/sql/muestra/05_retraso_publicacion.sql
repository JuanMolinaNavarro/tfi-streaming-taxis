-- Retraso entre el evento y su publicación, en milisegundos.
WITH r AS (
  SELECT TIMESTAMP_DIFF(publish_time, evento_ts, MILLISECOND) AS ms
  FROM taxi_bronce.muestra_plana
  WHERE evento_ts IS NOT NULL
)
SELECT
  ROUND(AVG(ms)) AS promedio,
  APPROX_QUANTILES(ms, 100)[OFFSET(50)] AS p50,
  APPROX_QUANTILES(ms, 100)[OFFSET(95)] AS p95,
  APPROX_QUANTILES(ms, 100)[OFFSET(99)] AS p99,
  MAX(ms) AS maximo,
  COUNTIF(ms < 0) AS eventos_del_futuro
FROM r;
