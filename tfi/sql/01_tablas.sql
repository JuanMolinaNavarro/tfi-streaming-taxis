-- Tablas de errores, plata y oro. Se puede ejecutar varias veces: no borra datos.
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

-- Una ventana puede tener varias filas, una por disparo. Para consultar, usar la vista.
CREATE TABLE IF NOT EXISTS taxi_oro.metricas_minuto (
  ventana_inicio TIMESTAMP NOT NULL OPTIONS (description = 'Minuto al que corresponde la fila'),
  disparo STRING NOT NULL OPTIONS (description = 'adelanto, a_tiempo o tardio'),
  numero INT64 NOT NULL OPTIONS (description = 'Orden del disparo dentro de la ventana'),
  viajes_en_curso INT64 NOT NULL OPTIONS (description = 'Viajes distintos con algun evento en el minuto'),
  pasajeros INT64 NOT NULL OPTIONS (description = 'Pasajeros de esos viajes'),
  ingresos FLOAT64 NOT NULL OPTIONS (description = 'Suma de meter_increment'),
  mensajes INT64 NOT NULL OPTIONS (description = 'Eventos validos y sin repetir'),
  ultimo_evento_ts TIMESTAMP NOT NULL OPTIONS (description = 'Hora del evento mas reciente incluido'),
  procesado_ts TIMESTAMP NOT NULL OPTIONS (description = 'Hora en que se calculo la fila')
)
PARTITION BY DATE(ventana_inicio);

-- Ultimo resultado de cada minuto. Es lo que lee el tablero.
CREATE OR REPLACE VIEW taxi_oro.v_metricas_minuto AS
SELECT *
FROM taxi_oro.metricas_minuto
WHERE TRUE
QUALIFY ROW_NUMBER() OVER (
  PARTITION BY ventana_inicio ORDER BY numero DESC, procesado_ts DESC) = 1;

CREATE TABLE IF NOT EXISTS taxi_oro.viajes (
  ride_id STRING NOT NULL,
  estado STRING NOT NULL OPTIONS (description = 'completo, sin_fin o sin_inicio'),
  inicio_ts TIMESTAMP,
  fin_ts TIMESTAMP,
  duracion_s FLOAT64 OPTIONS (description = 'Segundos entre inicio y fin'),
  tarifa_final FLOAT64 OPTIONS (description = 'meter_reading al terminar'),
  pasajeros INT64,
  origen_lat FLOAT64,
  origen_lon FLOAT64,
  destino_lat FLOAT64,
  destino_lon FLOAT64,
  procesado_ts TIMESTAMP NOT NULL OPTIONS (description = 'Hora en que se calculo la fila')
)
PARTITION BY DATE(procesado_ts)
CLUSTER BY estado;
