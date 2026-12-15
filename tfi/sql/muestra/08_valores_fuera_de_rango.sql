-- Valores inválidos, fuera de rango o nulos. Los límites de Nueva York son una caja aproximada.
SELECT
  COUNTIF(latitude NOT BETWEEN 40.4 AND 41.1 OR longitude NOT BETWEEN -74.3 AND -73.6) AS fuera_de_ny,
  COUNTIF(meter_reading < 0) AS tarifa_negativa,
  COUNTIF(meter_increment < 0) AS incremento_negativo,
  COUNTIF(passenger_count NOT BETWEEN 1 AND 6) AS pasajeros_raros,
  COUNTIF(ride_status NOT IN ('pickup', 'enroute', 'dropoff')) AS estado_desconocido,
  COUNTIF(ride_id IS NULL OR point_idx IS NULL OR evento_ts IS NULL
          OR latitude IS NULL OR longitude IS NULL OR meter_reading IS NULL
          OR meter_increment IS NULL OR ride_status IS NULL OR passenger_count IS NULL) AS con_campos_nulos
FROM taxi_bronce.muestra_plana;
