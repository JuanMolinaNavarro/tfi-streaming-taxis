-- Resume en taxi_oro.metricas_hora las horas entre 'desde' y 'hasta'.
-- Reemplaza lo que haya, asi que se puede repetir.
CREATE OR REPLACE PROCEDURE taxi_oro.calcular_horas(desde TIMESTAMP, hasta TIMESTAMP)
BEGIN
  DECLARE ini TIMESTAMP DEFAULT TIMESTAMP_TRUNC(desde, HOUR);
  DECLARE fin TIMESTAMP DEFAULT TIMESTAMP_ADD(
    TIMESTAMP_TRUNC(TIMESTAMP_SUB(hasta, INTERVAL 1 SECOND), HOUR), INTERVAL 1 HOUR);

  BEGIN TRANSACTION;
  DELETE FROM taxi_oro.metricas_hora WHERE hora >= ini AND hora < fin;

  INSERT INTO taxi_oro.metricas_hora
  WITH minutos AS (
    SELECT
      TIMESTAMP_TRUNC(ventana_inicio, HOUR) AS hora,
      COUNT(*) AS minutos_con_datos,
      ROUND(AVG(viajes_en_curso), 1) AS viajes_en_curso_prom,
      MAX(viajes_en_curso) AS viajes_en_curso_max,
      ROUND(AVG(pasajeros), 1) AS pasajeros_prom,
      ROUND(SUM(ingresos), 2) AS ingresos,
      SUM(mensajes) AS mensajes
    FROM taxi_oro.v_metricas_minuto
    WHERE ventana_inicio >= ini AND ventana_inicio < fin
    GROUP BY hora
  ),
  extremos AS (
    SELECT
      TIMESTAMP_TRUNC(evento_ts, HOUR) AS hora,
      COUNT(DISTINCT IF(ride_status = 'pickup', ride_id, NULL)) AS viajes_iniciados,
      COUNT(DISTINCT IF(ride_status = 'dropoff', ride_id, NULL)) AS viajes_terminados
    FROM taxi_plata.eventos_viaje
    WHERE evento_ts >= ini AND evento_ts < fin
      AND ride_id NOT LIKE 'prueba-%'
    GROUP BY hora
  )
  SELECT
    m.*,
    IFNULL(e.viajes_iniciados, 0),
    IFNULL(e.viajes_terminados, 0),
    CURRENT_TIMESTAMP()
  FROM minutos AS m
  LEFT JOIN extremos AS e USING (hora);
  COMMIT TRANSACTION;

EXCEPTION WHEN ERROR THEN
  ROLLBACK TRANSACTION;
  RAISE;
END;
