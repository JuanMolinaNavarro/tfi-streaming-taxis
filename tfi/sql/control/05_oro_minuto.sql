-- Ultimos 10 minutos de oro. 'a_tiempo' o 'tardio' es definitivo; 'adelanto' es parcial.
SELECT
  FORMAT_TIMESTAMP('%H:%M', ventana_inicio) AS minuto_utc,
  viajes_en_curso,
  pasajeros,
  ingresos,
  mensajes,
  disparo,
  numero + 1 AS disparos
FROM taxi_oro.v_metricas_minuto
ORDER BY ventana_inicio DESC
LIMIT 10;
