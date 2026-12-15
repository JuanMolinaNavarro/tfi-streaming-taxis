-- Pasa el JSON a columnas. Crea taxi_bronce.muestra_plana, que usan las consultas 03 a 08.
CREATE OR REPLACE TABLE taxi_bronce.muestra_plana AS
SELECT
  message_id,
  publish_time,
  BYTE_LENGTH(data) AS bytes,
  JSON_VALUE(data, '$.ride_id') AS ride_id,
  SAFE_CAST(JSON_VALUE(data, '$.point_idx') AS INT64) AS point_idx,
  SAFE_CAST(JSON_VALUE(data, '$.latitude') AS FLOAT64) AS latitude,
  SAFE_CAST(JSON_VALUE(data, '$.longitude') AS FLOAT64) AS longitude,
  SAFE_CAST(JSON_VALUE(data, '$.timestamp') AS TIMESTAMP) AS evento_ts,
  SAFE_CAST(JSON_VALUE(data, '$.meter_reading') AS FLOAT64) AS meter_reading,
  SAFE_CAST(JSON_VALUE(data, '$.meter_increment') AS FLOAT64) AS meter_increment,
  JSON_VALUE(data, '$.ride_status') AS ride_status,
  SAFE_CAST(JSON_VALUE(data, '$.passenger_count') AS INT64) AS passenger_count
FROM taxi_bronce.muestra;
