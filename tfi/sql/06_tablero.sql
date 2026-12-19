-- Vistas que lee el tablero de Looker Studio (consigna 5). Las horas van en hora de Argentina.
-- Los minutos muestran las ultimas 24 horas con datos y las zonas los ultimos 7 dias
-- con datos, para que el tablero no quede vacio cuando el pipeline esta apagado.
-- Cuan viejo es el dato lo dice v_tablero_ahora.

-- Un renglon por minuto cerrado. Responde P1 y P2.
-- El primer y el ultimo minuto de una corrida quedan a medio contar: no se muestran.
CREATE OR REPLACE VIEW taxi_oro.v_tablero_minutos AS
WITH cerrados AS (
  SELECT
    ventana_inicio, viajes_en_curso, pasajeros, ingresos, mensajes,
    SUM(ingresos) OVER (
      PARTITION BY TIMESTAMP_TRUNC(ventana_inicio, HOUR) ORDER BY ventana_inicio) AS ingresos_hora,
    TIMESTAMP_DIFF(ventana_inicio, LAG(ventana_inicio) OVER w, MINUTE) AS desde_anterior,
    TIMESTAMP_DIFF(LEAD(ventana_inicio) OVER w, ventana_inicio, MINUTE) AS hasta_siguiente,
    LAG(mensajes) OVER w AS mensajes_antes,
    LEAD(mensajes) OVER w AS mensajes_despues
  FROM taxi_oro.v_metricas_minuto
  WHERE ventana_inicio >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 30 DAY)
    -- Un minuto en 'adelanto' todavia se esta contando
    AND disparo != 'adelanto'
  WINDOW w AS (ORDER BY ventana_inicio)
)
SELECT
  DATETIME(ventana_inicio, 'America/Argentina/Buenos_Aires') AS minuto,
  viajes_en_curso,
  pasajeros,
  ingresos AS ingresos_minuto,
  ROUND(ingresos_hora, 2) AS ingresos_hora,
  mensajes
FROM cerrados
WHERE ventana_inicio >= TIMESTAMP_SUB((SELECT MAX(ventana_inicio) FROM cerrados), INTERVAL 24 HOUR)
  AND NOT (IFNULL(hasta_siguiente, 99) > 1 AND mensajes < 0.5 * mensajes_antes)
  AND NOT (IFNULL(desde_anterior, 99) > 1 AND mensajes < 0.5 * mensajes_despues);

-- Un solo renglon: el ultimo minuto cerrado y la hora del ultimo dato procesado.
CREATE OR REPLACE VIEW taxi_oro.v_tablero_ahora AS
WITH ultimo AS (
  SELECT * FROM taxi_oro.v_tablero_minutos ORDER BY minuto DESC LIMIT 1
),
dato AS (
  SELECT MAX(ultimo_evento_ts) AS ts
  FROM taxi_oro.metricas_minuto
  WHERE ventana_inicio >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 30 DAY)
)
SELECT
  -- Como texto: asi Looker Studio no filtra los indicadores por periodo
  FORMAT_DATETIME('%d/%m/%Y %H:%M', u.minuto) AS minuto,
  u.viajes_en_curso,
  u.pasajeros,
  u.ingresos_minuto,
  u.ingresos_hora,
  FORMAT_TIMESTAMP('%d/%m/%Y %H:%M:%S', d.ts, 'America/Argentina/Buenos_Aires') AS ultimo_dato,
  ROUND(TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), d.ts, SECOND) / 60, 1) AS atraso_min,
  -- Requerimiento R3: el tablero no puede atrasar mas de 2 minutos
  IF(TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), d.ts, SECOND) <= 120,
     'Al dia', 'Sin datos nuevos') AS estado
FROM ultimo AS u
CROSS JOIN dato AS d;

-- Un renglon por zona de origen. Responde P3 y alimenta el mapa.
-- Se actualiza cuando corre el flujo 'lotes'. Suma 7 dias: con pocas horas,
-- la mayoria de las zonas tiene muy pocos viajes y el promedio no dice nada.
CREATE OR REPLACE VIEW taxi_oro.v_tablero_zonas AS
WITH zonas AS (
  SELECT hora, zona, distrito, zona_lat, zona_lon, viajes, duracion_total_s, tarifa_total
  FROM taxi_oro.viajes_zona
  WHERE hora >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 30 DAY)
    AND zona_id != '0'
)
SELECT
  zona,
  distrito,
  -- Formato que pide el mapa de burbujas: latitud,longitud
  CONCAT(
    CAST(ROUND(ANY_VALUE(zona_lat), 5) AS STRING), ',',
    CAST(ROUND(ANY_VALUE(zona_lon), 5) AS STRING)) AS ubicacion,
  SUM(viajes) AS viajes,
  ROUND(SUM(duracion_total_s) / SUM(viajes) / 60, 1) AS duracion_prom_min,
  ROUND(SUM(tarifa_total) / SUM(viajes), 2) AS tarifa_prom
FROM zonas
WHERE hora > TIMESTAMP_SUB((SELECT MAX(hora) FROM zonas), INTERVAL 7 DAY)
GROUP BY zona, distrito;
