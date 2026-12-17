-- Recalcula plata y oro de un periodo desde los mensajes crudos de bronce.
-- Aplica las mismas reglas que beam/pipeline.py. Se puede repetir.
--   Plata: reemplaza las filas del periodo.
--   Oro por minuto: agrega una fila 'reproceso' solo en los minutos que faltan o cambian.
--     La vista v_metricas_minuto toma esa fila, y las anteriores quedan como historia.
--   Oro por viaje: rehace los viajes con algun extremo en el periodo.
-- Despues hay que volver a calcular las horas: lo hace orquestacion/lotes.yaml.
CREATE OR REPLACE PROCEDURE taxi_oro.reprocesar(desde TIMESTAMP, hasta TIMESTAMP)
BEGIN
  DECLARE ini TIMESTAMP DEFAULT TIMESTAMP_TRUNC(desde, MINUTE);
  DECLARE fin TIMESTAMP DEFAULT TIMESTAMP_TRUNC(hasta, MINUTE);
  DECLARE carpeta STRING DEFAULT CONCAT('gs://', @@project_id, '-taxi/bronce/');
  DECLARE en_transaccion BOOL DEFAULT FALSE;

  IF ini IS NULL OR fin IS NULL OR ini >= fin THEN
    RAISE USING MESSAGE = 'desde tiene que ser anterior a hasta';
  END IF;
  -- BigQuery no deja borrar filas insertadas hace menos de 30 minutos, y un viaje
  -- puede escribirse hasta 2 horas despues de su inicio
  IF fin > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 3 HOUR) THEN
    RAISE USING MESSAGE = 'El periodo tiene que haber terminado hace 3 horas o mas';
  END IF;

  -- Solo abre los archivos del periodo, con margen. El nombre trae la hora de inicio
  CREATE OR REPLACE TEMP TABLE eventos AS
  WITH campos AS (
    SELECT
      JSON_VALUE(linea, '$.ride_id') AS ride_id,
      SAFE_CAST(JSON_VALUE(linea, '$.point_idx') AS INT64) AS point_idx,
      JSON_VALUE(linea, '$.ride_status') AS ride_status,
      SAFE_CAST(JSON_VALUE(linea, '$.timestamp') AS TIMESTAMP) AS evento_ts,
      SAFE_CAST(JSON_VALUE(linea, '$.latitude') AS FLOAT64) AS latitude,
      SAFE_CAST(JSON_VALUE(linea, '$.longitude') AS FLOAT64) AS longitude,
      SAFE_CAST(JSON_VALUE(linea, '$.meter_reading') AS FLOAT64) AS meter_reading,
      SAFE_CAST(JSON_VALUE(linea, '$.meter_increment') AS FLOAT64) AS meter_increment,
      SAFE_CAST(JSON_VALUE(linea, '$.passenger_count') AS INT64) AS passenger_count
    FROM taxi_bronce.crudo
    WHERE _FILE_NAME BETWEEN
      CONCAT(carpeta, FORMAT_TIMESTAMP('%Y-%m-%d/%H_%M', TIMESTAMP_SUB(ini, INTERVAL 15 MINUTE)))
      AND CONCAT(carpeta, FORMAT_TIMESTAMP('%Y-%m-%d/%H_%M', TIMESTAMP_ADD(fin, INTERVAL 15 MINUTE)))
  )
  SELECT *, TIMESTAMP_TRUNC(evento_ts, MINUTE) AS minuto
  FROM campos
  WHERE ride_id != ''
    AND evento_ts >= TIMESTAMP_SUB(ini, INTERVAL 1 MINUTE) AND evento_ts < fin
    AND ride_status IN ('pickup', 'enroute', 'dropoff')
    AND latitude BETWEEN 40.4 AND 41.1 AND longitude BETWEEN -74.3 AND -73.6
    AND meter_reading >= 0 AND meter_increment >= 0
    AND passenger_count >= 0 AND point_idx >= 0
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY ride_id, point_idx, ride_status ORDER BY evento_ts) = 1;

  -- El primer minuto de una corrida esta incompleto en bronce: no se toca.
  -- Se reconoce porque el minuto anterior no tiene datos
  CREATE OR REPLACE TEMP TABLE minutos AS
  SELECT
    minuto,
    COUNT(*) AS viajes_en_curso,
    SUM(pasajeros) AS pasajeros,
    ROUND(SUM(ingresos), 2) AS ingresos,
    SUM(mensajes) AS mensajes,
    MAX(ultimo) AS ultimo
  FROM (
    SELECT minuto, ride_id, ANY_VALUE(passenger_count) AS pasajeros,
      SUM(meter_increment) AS ingresos, COUNT(*) AS mensajes, MAX(evento_ts) AS ultimo
    FROM eventos
    GROUP BY minuto, ride_id)
  GROUP BY minuto
  QUALIFY TIMESTAMP_DIFF(minuto, LAG(minuto) OVER (ORDER BY minuto), MINUTE) = 1;

  CREATE OR REPLACE TEMP TABLE corregidos AS
  SELECT
    n.*,
    IFNULL(a.numero + 1, 0) AS numero
  FROM minutos AS n
  LEFT JOIN taxi_oro.v_metricas_minuto AS a ON a.ventana_inicio = n.minuto
  WHERE a.ventana_inicio IS NULL
    OR a.mensajes != n.mensajes
    OR a.viajes_en_curso != n.viajes_en_curso
    OR a.pasajeros != n.pasajeros
    OR ABS(a.ingresos - n.ingresos) > 0.05;

  -- Viajes con algun extremo en el periodo
  CREATE OR REPLACE TEMP TABLE tocados AS
  SELECT DISTINCT ride_id
  FROM eventos
  WHERE ride_status != 'enroute' AND minuto IN (SELECT minuto FROM minutos);

  BEGIN TRANSACTION;
  SET en_transaccion = TRUE;

  DELETE FROM taxi_plata.eventos_viaje
  WHERE evento_ts >= ini AND evento_ts < fin
    AND TIMESTAMP_TRUNC(evento_ts, MINUTE) IN (SELECT minuto FROM minutos)
    AND ride_id NOT LIKE 'prueba-%';

  INSERT INTO taxi_plata.eventos_viaje (
    ride_id, point_idx, ride_status, evento_ts, latitude, longitude,
    meter_reading, meter_increment, passenger_count, ingreso_ts)
  SELECT
    ride_id, point_idx, ride_status, evento_ts, latitude, longitude,
    meter_reading, meter_increment, passenger_count, CURRENT_TIMESTAMP()
  FROM eventos
  WHERE ride_status != 'enroute' AND minuto IN (SELECT minuto FROM minutos);

  INSERT INTO taxi_oro.metricas_minuto (
    ventana_inicio, disparo, numero, viajes_en_curso, pasajeros, ingresos,
    mensajes, ultimo_evento_ts, procesado_ts)
  SELECT
    minuto, 'reproceso', numero, viajes_en_curso, pasajeros, ingresos,
    mensajes, ultimo, CURRENT_TIMESTAMP()
  FROM corregidos;

  DELETE FROM taxi_oro.viajes WHERE ride_id IN (SELECT ride_id FROM tocados);

  -- El otro extremo puede estar fuera del periodo: se busca en toda plata
  INSERT INTO taxi_oro.viajes (
    ride_id, estado, inicio_ts, fin_ts, duracion_s, tarifa_final, pasajeros,
    origen_lat, origen_lon, destino_lat, destino_lon, procesado_ts)
  WITH extremos AS (
    SELECT
      ride_id,
      ANY_VALUE(IF(ride_status = 'pickup', e, NULL)) AS i,
      ANY_VALUE(IF(ride_status = 'dropoff', e, NULL)) AS f
    FROM taxi_plata.eventos_viaje AS e
    WHERE ride_id IN (SELECT ride_id FROM tocados)
    GROUP BY ride_id
  )
  SELECT
    ride_id,
    CASE WHEN i.ride_id IS NULL THEN 'sin_inicio'
         WHEN f.ride_id IS NULL THEN 'sin_fin' ELSE 'completo' END,
    i.evento_ts,
    f.evento_ts,
    ROUND(TIMESTAMP_DIFF(f.evento_ts, i.evento_ts, MILLISECOND) / 1000, 1),
    ROUND(f.meter_reading, 2),
    IFNULL(f.passenger_count, i.passenger_count),
    i.latitude, i.longitude, f.latitude, f.longitude,
    CURRENT_TIMESTAMP()
  FROM extremos;

  INSERT INTO taxi_calidad.reprocesos (
    ejecutado_ts, desde, hasta, mensajes, minutos_leidos, minutos_corregidos,
    filas_plata, viajes)
  SELECT
    CURRENT_TIMESTAMP(), ini, fin,
    (SELECT SUM(mensajes) FROM minutos),
    (SELECT COUNT(*) FROM minutos),
    (SELECT COUNT(*) FROM corregidos),
    (SELECT COUNT(*) FROM eventos
     WHERE ride_status != 'enroute' AND minuto IN (SELECT minuto FROM minutos)),
    (SELECT COUNT(*) FROM tocados);
  COMMIT TRANSACTION;

EXCEPTION WHEN ERROR THEN
  IF en_transaccion THEN
    ROLLBACK TRANSACTION;
  END IF;
  RAISE;
END;
