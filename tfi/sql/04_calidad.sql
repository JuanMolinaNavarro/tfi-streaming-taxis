-- Controles de calidad automaticos, uno por hora de datos (consigna 7).
-- 'falla' si el valor supera el umbral. Reemplaza lo que haya, asi que se puede repetir.
CREATE OR REPLACE PROCEDURE taxi_calidad.controlar(desde TIMESTAMP, hasta TIMESTAMP)
BEGIN
  DECLARE ini TIMESTAMP DEFAULT TIMESTAMP_TRUNC(desde, HOUR);
  DECLARE fin TIMESTAMP DEFAULT TIMESTAMP_ADD(
    TIMESTAMP_TRUNC(TIMESTAMP_SUB(hasta, INTERVAL 1 SECOND), HOUR), INTERVAL 1 HOUR);

  BEGIN TRANSACTION;
  DELETE FROM taxi_calidad.resultados WHERE hora >= ini AND hora < fin;

  INSERT INTO taxi_calidad.resultados
  WITH minutos AS (
    SELECT
      ventana_inicio,
      mensajes,
      TIMESTAMP_DIFF(ventana_inicio, LAG(ventana_inicio) OVER w, MINUTE) AS desde_anterior,
      TIMESTAMP_DIFF(LEAD(ventana_inicio) OVER w, ventana_inicio, MINUTE) AS hasta_siguiente,
      LAG(mensajes) OVER w AS mensajes_antes,
      TIMESTAMP_DIFF(
        LAG(ventana_inicio) OVER w, LAG(ventana_inicio, 2) OVER w, MINUTE) AS anterior_previo
    FROM taxi_oro.v_metricas_minuto
    -- Dos horas mas, para saber si el pipeline siguio encendido
    WHERE ventana_inicio >= TIMESTAMP_SUB(ini, INTERVAL 1 HOUR)
      AND ventana_inicio < TIMESTAMP_ADD(fin, INTERVAL 2 HOUR)
      -- Con el pipeline encendido, los ultimos minutos todavia no son definitivos
      AND ventana_inicio < TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 5 MINUTE)
      AND disparo != 'adelanto'
    WINDOW w AS (ORDER BY ventana_inicio)
  ),
  por_hora AS (
    SELECT
      TIMESTAMP_TRUNC(ventana_inicio, HOUR) AS hora,
      SUM(mensajes) AS mensajes,
      -- Un corte de mas de 30 minutos es el pipeline apagado, no una falla
      SUM(IF(desde_anterior BETWEEN 2 AND 30, desde_anterior - 1, 0)) AS faltantes,
      -- El primer y el ultimo minuto de una corrida estan incompletos: no se comparan
      MAX(IF(desde_anterior = 1 AND anterior_previo = 1 AND hasta_siguiente = 1,
             100 * ABS(mensajes / mensajes_antes - 1), NULL)) AS salto
    FROM minutos
    GROUP BY hora
  ),
  -- Se cuentan por el minuto del evento y solo en los minutos ya cerrados,
  -- para dividir por los mensajes de esos mismos minutos
  errores AS (
    SELECT
      TIMESTAMP_TRUNC(m.ventana_inicio, HOUR) AS hora,
      COUNTIF(e.motivo = 'valor_negativo') AS negativos,
      COUNTIF(e.motivo = 'fuera_de_nueva_york') AS afuera
    FROM (
      SELECT
        motivo,
        TIMESTAMP_TRUNC(SAFE.TIMESTAMP(JSON_VALUE(crudo, '$.timestamp')), MINUTE) AS minuto
      FROM taxi_bronce.errores
      WHERE ingreso_ts >= ini AND ingreso_ts < TIMESTAMP_ADD(fin, INTERVAL 1 HOUR)
        AND motivo IN ('valor_negativo', 'fuera_de_nueva_york')
    ) AS e
    JOIN minutos AS m ON m.ventana_inicio = e.minuto
    GROUP BY hora
  ),
  eventos AS (
    SELECT ride_id, point_idx, ride_status, evento_ts, passenger_count,
      TIMESTAMP_TRUNC(evento_ts, HOUR) AS hora
    FROM taxi_plata.eventos_viaje
    WHERE evento_ts >= ini AND evento_ts < TIMESTAMP_ADD(fin, INTERVAL 2 HOUR)
      AND ride_id NOT LIKE 'prueba-%'
  ),
  inicios AS (
    SELECT
      i.hora,
      100 * COUNTIF(f.ride_id IS NULL) / COUNT(*) AS sin_fin,
      100 * COUNTIF(i.passenger_count NOT BETWEEN 1 AND 6) / COUNT(*) AS pasajeros
    FROM eventos AS i
    LEFT JOIN (
      SELECT DISTINCT ride_id FROM eventos WHERE ride_status = 'dropoff') AS f USING (ride_id)
    WHERE i.ride_status = 'pickup'
    GROUP BY i.hora
  ),
  repetidos AS (
    SELECT hora, SUM(n - 1) AS repetidos
    FROM (
      SELECT hora, COUNT(*) AS n
      FROM eventos
      GROUP BY hora, ride_id, point_idx, ride_status)
    GROUP BY hora
  ),
  duraciones AS (
    SELECT
      TIMESTAMP_TRUNC(fin_ts, HOUR) AS hora,
      COUNTIF(duracion_s <= 0 OR duracion_s > 3 * 3600) AS imposibles
    FROM taxi_oro.viajes
    WHERE estado = 'completo' AND procesado_ts >= ini AND fin_ts >= ini AND fin_ts < fin
    GROUP BY hora
  ),
  -- Un viaje sin fin se puede juzgar si el pipeline siguio encendido 2 horas mas
  seguimiento AS (
    SELECT
      h.hora,
      COUNTIF(m.ventana_inicio >= TIMESTAMP_ADD(h.hora, INTERVAL 1 HOUR)
        AND m.ventana_inicio < TIMESTAMP_ADD(h.hora, INTERVAL 3 HOUR)) >= 118 AS evaluable
    FROM por_hora AS h CROSS JOIN minutos AS m
    GROUP BY h.hora
  ),
  valores AS (
    SELECT h.hora, c.control, c.valor, c.umbral, c.unidad
    FROM por_hora AS h
    LEFT JOIN errores AS e USING (hora)
    LEFT JOIN inicios AS i USING (hora)
    LEFT JOIN repetidos AS r USING (hora)
    LEFT JOIN duraciones AS d USING (hora)
    LEFT JOIN seguimiento AS s USING (hora)
    CROSS JOIN UNNEST([
      STRUCT('viajes_sin_fin' AS control, IF(s.evaluable, i.sin_fin, NULL) AS valor,
        1.0 AS umbral, '% de los inicios' AS unidad),
      ('importes_negativos', 100 * IFNULL(e.negativos, 0) / h.mensajes, 0.1, '% de los mensajes'),
      ('fuera_de_nueva_york', 100 * IFNULL(e.afuera, 0) / h.mensajes, 0.5, '% de los mensajes'),
      ('salto_de_volumen', h.salto, 50.0, '% entre minutos seguidos'),
      ('minutos_faltantes', h.faltantes, 0.0, 'minutos'),
      ('duraciones_imposibles', IFNULL(d.imposibles, 0), 0.0, 'viajes'),
      ('repetidos_en_plata', IFNULL(r.repetidos, 0), 0.0, 'filas'),
      ('pasajeros_fuera_de_rango', i.pasajeros, 1.0, '% de los inicios')
    ]) AS c
    WHERE h.hora >= ini AND h.hora < fin
  )
  SELECT
    hora, control, ROUND(valor, 4), umbral, unidad,
    CASE WHEN valor IS NULL THEN 'no_evaluable' WHEN valor > umbral THEN 'falla' ELSE 'ok' END,
    CURRENT_TIMESTAMP()
  FROM valores;
  COMMIT TRANSACTION;

EXCEPTION WHEN ERROR THEN
  ROLLBACK TRANSACTION;
  RAISE;
END;
