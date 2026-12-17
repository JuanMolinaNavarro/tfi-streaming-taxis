-- Que paso con cada evento de probar_tardios.sh.
--   prueba-dentro: filas_en_plata 1, y un disparo 'tardio' que suma mensajes a su minuto.
--   prueba-fuera: filas_en_plata 1, sin ningun disparo posterior. Oro no cambio.
WITH pruebas AS (
  SELECT
    ride_id,
    TIMESTAMP_TRUNC(evento_ts, MINUTE) AS ventana_inicio,
    MIN(ingreso_ts) AS ingreso_ts,
    COUNT(*) AS filas_en_plata
  FROM taxi_plata.eventos_viaje
  WHERE REGEXP_CONTAINS(ride_id, r'^prueba-(dentro|fuera)-')
  GROUP BY ride_id, ventana_inicio
)
SELECT
  p.ride_id,
  FORMAT_TIMESTAMP('%H:%M', p.ventana_inicio) AS minuto,
  FORMAT_TIMESTAMP('%H:%M:%S', p.ingreso_ts) AS llego,
  p.filas_en_plata,
  MAX(IF(m.disparo = 'a_tiempo', m.mensajes, NULL)) AS mensajes_definitivo,
  MAX(IF(m.disparo = 'tardio', m.mensajes, NULL)) AS mensajes_corregido,
  COUNTIF(m.disparo = 'tardio') AS disparos_tardios
FROM pruebas AS p
LEFT JOIN taxi_oro.metricas_minuto AS m USING (ventana_inicio)
GROUP BY p.ride_id, p.ventana_inicio, p.ingreso_ts, p.filas_en_plata
ORDER BY llego;
