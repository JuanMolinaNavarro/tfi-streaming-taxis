-- Mensajes y MB por segundo. Descarta el primer y el último segundo, que están incompletos.
WITH s AS (
  SELECT TIMESTAMP_TRUNC(publish_time, SECOND) AS seg, COUNT(*) AS msgs, SUM(bytes) AS b
  FROM taxi_bronce.muestra_plana
  GROUP BY seg
)
SELECT
  COUNT(*) AS segundos,
  MIN(msgs) AS msgs_min,
  ROUND(AVG(msgs)) AS msgs_prom,
  MAX(msgs) AS msgs_max,
  ROUND(AVG(b) / 1e6, 3) AS mb_seg_prom,
  ROUND(MAX(b) / 1e6, 3) AS mb_seg_max,
  ROUND(SUM(b) / SUM(msgs)) AS bytes_por_msg
FROM s
WHERE seg > (SELECT MIN(seg) FROM s) AND seg < (SELECT MAX(seg) FROM s);
