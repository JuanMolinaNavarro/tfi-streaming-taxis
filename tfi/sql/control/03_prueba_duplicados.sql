-- Viajes de prueba enviados con probar_errores.sh. Cada uno se mando dos veces: 'filas' tiene que dar 1.
SELECT ride_id, COUNT(*) AS filas, MAX(ingreso_ts) AS ingreso
FROM taxi_plata.eventos_viaje
WHERE ride_id LIKE 'prueba-%'
GROUP BY ride_id
ORDER BY ingreso DESC;
