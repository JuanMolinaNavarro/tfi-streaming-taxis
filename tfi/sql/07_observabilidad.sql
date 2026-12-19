-- Vistas de observabilidad (consignas 7 y 8): frescura de extremo a extremo, volumen
-- por minuto frente al esperado y costo por hora junto a las metricas tecnicas.

-- Un renglon por minuto con datos, de los ultimos 7 dias.
--   retraso_s:  segundos entre el fin del minuto y su resultado definitivo en oro.
--               Mide todo el recorrido: Pub/Sub, Dataflow y BigQuery.
--   esperados:  promedio de la media hora anterior. Vacio si no hubo datos.
CREATE OR REPLACE VIEW taxi_calidad.v_minutos AS
WITH disparos AS (
  SELECT
    ventana_inicio,
    MIN(IF(disparo = 'a_tiempo', procesado_ts, NULL)) AS definitivo_ts,
    MIN(procesado_ts) AS primer_ts,
    -- Cada disparo trae el total de la ventana
    MAX(mensajes) AS mensajes
  FROM taxi_oro.metricas_minuto
  WHERE ventana_inicio >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY)
    AND disparo != 'reproceso'
  GROUP BY ventana_inicio
),
con_esperado AS (
  SELECT
    *,
    AVG(mensajes) OVER (
      ORDER BY UNIX_SECONDS(ventana_inicio) RANGE BETWEEN 1800 PRECEDING AND 60 PRECEDING) AS esperados,
    TIMESTAMP_DIFF(
      definitivo_ts, TIMESTAMP_ADD(ventana_inicio, INTERVAL 1 MINUTE), MILLISECOND) / 1000 AS retraso_s
  FROM disparos
)
SELECT
  ventana_inicio AS minuto,
  mensajes,
  CAST(ROUND(esperados) AS INT64) AS esperados,
  ROUND(100 * mensajes / NULLIF(esperados, 0), 1) AS volumen_pct,
  -- Primer adelanto: cuanto tarda el minuto en aparecer en el tablero
  ROUND(TIMESTAMP_DIFF(primer_ts, ventana_inicio, MILLISECOND) / 1000, 1) AS primer_dato_s,
  ROUND(retraso_s, 1) AS retraso_s,
  -- Requerimiento R2: el definitivo, menos de 2 minutos despues de cerrar el minuto
  IFNULL(retraso_s < 120, FALSE) AS a_tiempo
FROM con_esperado;

-- Un renglon por hora con gasto. El costo sale de la exportacion de facturacion,
-- que llega con varias horas de demora: las ultimas horas aparecen incompletas.
-- 'costo' es lo consumido antes de descontar el credito de prueba.
CREATE OR REPLACE VIEW taxi_calidad.v_costo_hora AS
WITH costo AS (
  SELECT
    TIMESTAMP_TRUNC(usage_start_time, HOUR) AS hora,
    SUM(cost) AS costo,
    SUM(IF(service.description = 'Cloud Dataflow', cost, 0)) AS dataflow,
    SUM(IF(service.description = 'Cloud Pub/Sub', cost, 0)) AS pubsub,
    SUM(IF(service.description = 'BigQuery', cost, 0)) AS bigquery,
    SUM(IF(service.description = 'Cloud Storage', cost, 0)) AS storage,
    SUM((SELECT IFNULL(SUM(c.amount), 0) FROM UNNEST(credits) AS c)) AS credito,
    ANY_VALUE(currency) AS moneda
  FROM `facturacion.gcp_billing_export_v1_*`
  -- Solo este proyecto: la cuenta de facturacion puede tener otros
  WHERE project.id = (SELECT ANY_VALUE(table_catalog) FROM taxi_oro.INFORMATION_SCHEMA.TABLES)
    AND usage_start_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 30 DAY)
  GROUP BY hora
),
minutos AS (
  SELECT
    TIMESTAMP_TRUNC(minuto, HOUR) AS hora,
    COUNT(*) AS minutos_con_datos,
    SUM(mensajes) AS mensajes,
    APPROX_QUANTILES(retraso_s, 100)[OFFSET(95)] AS retraso_p95_s,
    COUNTIF(a_tiempo) AS minutos_a_tiempo
  FROM taxi_calidad.v_minutos
  GROUP BY hora
)
SELECT
  DATETIME(c.hora, 'America/Argentina/Buenos_Aires') AS hora,
  ROUND(c.costo, 4) AS costo,
  ROUND(c.dataflow, 4) AS dataflow,
  ROUND(c.pubsub, 4) AS pubsub,
  ROUND(c.bigquery, 4) AS bigquery,
  ROUND(c.storage, 4) AS storage,
  ROUND(c.costo - c.dataflow - c.pubsub - c.bigquery - c.storage, 4) AS otros,
  ROUND(c.credito, 4) AS credito,
  c.moneda,
  -- Requerimiento R8: hasta USD 1,50 por hora encendido
  c.costo <= 1.5 AS dentro_del_limite,
  m.minutos_con_datos,
  m.minutos_a_tiempo,
  m.mensajes,
  ROUND(m.mensajes / NULLIF(m.minutos_con_datos, 0) / 60) AS mensajes_por_segundo,
  ROUND(m.retraso_p95_s, 1) AS retraso_p95_s,
  ROUND(1e6 * c.costo / NULLIF(m.mensajes, 0), 3) AS costo_por_millon_de_mensajes
FROM costo AS c
LEFT JOIN minutos AS m USING (hora)
WHERE c.costo >= 0.01;
