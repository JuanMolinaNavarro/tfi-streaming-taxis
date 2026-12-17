-- Recalcula cada minuto desde los mensajes crudos de bronce y lo compara con plata y oro.
-- Las tres columnas 'dif' tienen que dar 0: significa que el pipeline no perdio ni repitio nada.
-- Deja afuera los minutos incompletos del principio y del final de cada corrida.
-- Los eventos de prueba no estan en bronce: suman 1 o 2 en el minuto en que se enviaron.
WITH crudo AS (
  SELECT DISTINCT
    JSON_VALUE(linea, '$.ride_id') AS ride_id,
    JSON_VALUE(linea, '$.point_idx') AS point_idx,
    JSON_VALUE(linea, '$.ride_status') AS ride_status,
    TIMESTAMP_TRUNC(TIMESTAMP(JSON_VALUE(linea, '$.timestamp')), MINUTE) AS minuto
  FROM taxi_bronce.crudo
  WHERE SAFE_CAST(JSON_VALUE(linea, '$.latitude') AS FLOAT64) BETWEEN 40.4 AND 41.1
    AND SAFE_CAST(JSON_VALUE(linea, '$.longitude') AS FLOAT64) BETWEEN -74.3 AND -73.6
    AND SAFE_CAST(JSON_VALUE(linea, '$.meter_reading') AS FLOAT64) >= 0
    AND SAFE_CAST(JSON_VALUE(linea, '$.meter_increment') AS FLOAT64) >= 0
),
bronce AS (
  SELECT
    minuto,
    COUNT(*) AS mensajes,
    COUNT(DISTINCT ride_id) AS viajes,
    COUNTIF(ride_status != 'enroute') AS extremos,
    -- Un minuto esta completo si tambien hay datos de los 2 anteriores y los 4 siguientes
    COUNT(*) OVER (
      ORDER BY UNIX_SECONDS(minuto) RANGE BETWEEN 120 PRECEDING AND 240 FOLLOWING) = 7 AS completo
  FROM crudo
  GROUP BY minuto
),
plata AS (
  SELECT TIMESTAMP_TRUNC(evento_ts, MINUTE) AS minuto, COUNT(*) AS extremos
  FROM taxi_plata.eventos_viaje
  WHERE ride_id NOT LIKE 'prueba-%'
  GROUP BY minuto
)
SELECT
  FORMAT_TIMESTAMP('%d/%m %H:%M', b.minuto) AS minuto_utc,
  b.mensajes AS mensajes_bronce,
  COALESCE(o.mensajes, 0) - b.mensajes AS dif_mensajes_oro,
  COALESCE(o.viajes_en_curso, 0) - b.viajes AS dif_viajes_oro,
  COALESCE(p.extremos, 0) - b.extremos AS dif_plata,
  o.disparo
FROM bronce AS b
LEFT JOIN taxi_oro.v_metricas_minuto AS o ON o.ventana_inicio = b.minuto
LEFT JOIN plata AS p ON p.minuto = b.minuto
WHERE b.completo
ORDER BY b.minuto;
