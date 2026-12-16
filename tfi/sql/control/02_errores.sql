-- Rechazos por motivo, con un ejemplo de cada uno.
SELECT
  motivo,
  COUNT(*) AS mensajes,
  ANY_VALUE(detalle) AS ejemplo,
  MAX(ingreso_ts) AS ultimo
FROM taxi_bronce.errores
GROUP BY motivo
ORDER BY mensajes DESC;
