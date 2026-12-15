-- Eventos que llegan desordenados dentro de un mismo viaje.
WITH o AS (
  SELECT point_idx,
         LAG(point_idx) OVER (PARTITION BY ride_id ORDER BY publish_time) AS previo
  FROM taxi_bronce.muestra_plana
)
SELECT
  COUNTIF(point_idx < previo) AS desordenados,
  ROUND(100 * SAFE_DIVIDE(COUNTIF(point_idx < previo), COUNTIF(previo IS NOT NULL)), 3) AS porcentaje
FROM o;
