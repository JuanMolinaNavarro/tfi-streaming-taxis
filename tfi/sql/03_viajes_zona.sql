-- Duracion y tarifa de los viajes completos segun la zona de origen (pregunta P3).
-- Cruza las coordenadas con las zonas de taxi del dataset publico de BigQuery.
-- Reemplaza lo que haya, asi que se puede repetir.
CREATE OR REPLACE PROCEDURE taxi_oro.calcular_zonas(desde TIMESTAMP, hasta TIMESTAMP)
BEGIN
  DECLARE ini TIMESTAMP DEFAULT TIMESTAMP_TRUNC(desde, HOUR);
  DECLARE fin TIMESTAMP DEFAULT TIMESTAMP_ADD(
    TIMESTAMP_TRUNC(TIMESTAMP_SUB(hasta, INTERVAL 1 SECOND), HOUR), INTERVAL 1 HOUR);

  BEGIN TRANSACTION;
  DELETE FROM taxi_oro.viajes_zona WHERE hora >= ini AND hora < fin;

  INSERT INTO taxi_oro.viajes_zona
  WITH completos AS (
    SELECT ride_id, fin_ts, duracion_s, tarifa_final, origen_lat, origen_lon
    FROM taxi_oro.viajes
    WHERE estado = 'completo'
      AND procesado_ts >= ini  -- un viaje se procesa despues de terminar
      AND fin_ts >= ini AND fin_ts < fin
      AND ride_id NOT LIKE 'prueba-%'
    QUALIFY ROW_NUMBER() OVER (PARTITION BY ride_id ORDER BY procesado_ts DESC) = 1
  ),
  zonas AS (
    SELECT zone_id, zone_name, borough, zone_geom, ST_CENTROID(zone_geom) AS centro
    FROM `bigquery-public-data.new_york_taxi_trips.taxi_zone_geom`
  ),
  con_zona AS (
    SELECT v.*, z.zone_id, z.zone_name, z.borough, z.centro
    FROM completos AS v
    LEFT JOIN zonas AS z
      ON ST_INTERSECTS(z.zone_geom, ST_GEOGPOINT(v.origen_lon, v.origen_lat))
    -- Un punto sobre el limite puede tocar dos zonas
    QUALIFY ROW_NUMBER() OVER (PARTITION BY v.ride_id ORDER BY z.zone_id) = 1
  )
  SELECT
    TIMESTAMP_TRUNC(fin_ts, HOUR) AS hora,
    IFNULL(zone_id, '0') AS zona_id,
    ANY_VALUE(IFNULL(zone_name, 'Sin zona')) AS zona,
    ANY_VALUE(borough) AS distrito,
    ROUND(ANY_VALUE(ST_Y(centro)), 5) AS zona_lat,
    ROUND(ANY_VALUE(ST_X(centro)), 5) AS zona_lon,
    COUNT(*) AS viajes,
    ROUND(SUM(duracion_s), 1) AS duracion_total_s,
    ROUND(SUM(tarifa_final), 2) AS tarifa_total,
    CURRENT_TIMESTAMP()
  FROM con_zona
  GROUP BY hora, zona_id;
  COMMIT TRANSACTION;

EXCEPTION WHEN ERROR THEN
  ROLLBACK TRANSACTION;
  RAISE;
END;
