-- Duplicados: reenvíos de Pub/Sub y puntos de viaje repetidos (estos incluyen a los primeros).
SELECT
  COUNT(*) AS total,
  COUNT(*) - COUNT(DISTINCT message_id) AS reenvios_pubsub,
  COUNT(*) - COUNT(DISTINCT TO_JSON_STRING(STRUCT(ride_id, point_idx, ride_status))) AS puntos_repetidos
FROM taxi_bronce.muestra_plana;
