-- Viajes por estado. 'repetidos' tiene que dar 0.
-- 'sin_inicio' y 'sin_fin' salen una hora despues, o al apagar el pipeline.
SELECT
  estado,
  COUNT(*) AS viajes,
  COUNT(*) - COUNT(DISTINCT ride_id) AS repetidos,
  ROUND(AVG(duracion_s) / 60, 1) AS duracion_media_min,
  ROUND(AVG(tarifa_final), 2) AS tarifa_media
FROM taxi_oro.viajes
WHERE procesado_ts >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 DAY)
  AND ride_id NOT LIKE 'prueba-%'
GROUP BY estado
ORDER BY estado;
