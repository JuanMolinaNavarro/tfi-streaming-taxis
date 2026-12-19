-- Costo por hora junto a las metricas tecnicas (consigna 8).
-- La facturacion llega con varias horas de demora.
SELECT *
FROM taxi_calidad.v_costo_hora
ORDER BY hora DESC
LIMIT 48;
