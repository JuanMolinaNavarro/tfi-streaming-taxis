-- Porcentaje de mensajes por estado del viaje.
SELECT
  ride_status,
  COUNT(*) AS mensajes,
  ROUND(100 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) AS porcentaje
FROM taxi_bronce.muestra_plana
GROUP BY ride_status
ORDER BY mensajes DESC;
