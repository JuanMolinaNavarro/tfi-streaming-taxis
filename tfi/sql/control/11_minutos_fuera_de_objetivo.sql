-- Minutos de las ultimas 24 horas que gastaron presupuesto de error: sin datos,
-- sin resultado definitivo o con mas de 2 minutos de retraso. Sirve para ubicar
-- una falla en el tiempo y medir cuanto duro.
WITH esperados AS (
  SELECT minuto
  FROM UNNEST(GENERATE_TIMESTAMP_ARRAY(
    TIMESTAMP_SUB(TIMESTAMP_TRUNC(CURRENT_TIMESTAMP(), MINUTE), INTERVAL 24 * 60 + 4 MINUTE),
    TIMESTAMP_SUB(TIMESTAMP_TRUNC(CURRENT_TIMESTAMP(), MINUTE), INTERVAL 5 MINUTE),
    INTERVAL 1 MINUTE)) AS minuto
)
SELECT
  DATETIME(e.minuto, 'America/Argentina/Buenos_Aires') AS minuto,
  CASE
    WHEN m.minuto IS NULL THEN 'sin datos'
    WHEN m.retraso_s IS NULL THEN 'sin resultado definitivo'
    ELSE 'retraso mayor a 2 minutos'
  END AS motivo,
  m.mensajes,
  m.esperados,
  m.retraso_s
FROM esperados AS e
LEFT JOIN taxi_calidad.v_minutos AS m USING (minuto)
WHERE NOT IFNULL(m.a_tiempo, FALSE)
ORDER BY e.minuto;
