-- Tablas de plata y de errores. Se puede ejecutar varias veces: no borra datos.
-- Retencion segun R7 de docs/requerimientos.md

CREATE TABLE IF NOT EXISTS taxi_bronce.errores (
  ingreso_ts TIMESTAMP NOT NULL OPTIONS (description = 'Hora en que el pipeline lo rechazo'),
  motivo STRING NOT NULL OPTIONS (description = 'Codigo del rechazo'),
  detalle STRING OPTIONS (description = 'Campo o valor que causo el rechazo'),
  crudo STRING OPTIONS (description = 'Mensaje original')
)
PARTITION BY DATE(ingreso_ts)
OPTIONS (partition_expiration_days = 14);

CREATE TABLE IF NOT EXISTS taxi_plata.eventos_viaje (
  ride_id STRING NOT NULL,
  point_idx INT64 NOT NULL,
  ride_status STRING NOT NULL OPTIONS (description = 'pickup o dropoff'),
  evento_ts TIMESTAMP NOT NULL OPTIONS (description = 'Hora del evento'),
  latitude FLOAT64,
  longitude FLOAT64,
  meter_reading FLOAT64,
  meter_increment FLOAT64,
  passenger_count INT64,
  ingreso_ts TIMESTAMP NOT NULL OPTIONS (description = 'Hora en que lo proceso el pipeline')
)
PARTITION BY DATE(evento_ts)
CLUSTER BY ride_id
OPTIONS (partition_expiration_days = 30);
