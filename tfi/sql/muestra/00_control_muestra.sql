-- Control de la muestra: cantidad de mensajes y período que cubre.
SELECT
  COUNT(*) AS filas,
  MIN(publish_time) AS desde,
  MAX(publish_time) AS hasta
FROM taxi_bronce.muestra;
