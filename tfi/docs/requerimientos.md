# Caracterización de la fuente y requerimientos

Consigna 1. Las mediciones salen de una muestra propia del tópico público `projects/pubsub-public-data/topics/taxirides-realtime`, tomada el 15/12/2026.

## 1. La fuente

### 1.1 Esquema del mensaje

Cada mensaje es un JSON con una posición de un viaje. Además trae un atributo, `ts`, con la hora del evento.

| Campo | Tipo | Contenido |
|---|---|---|
| `ride_id` | texto | Identificador del viaje |
| `point_idx` | entero | Número de orden del punto dentro del viaje |
| `latitude`, `longitude` | decimal | Posición del taxi |
| `timestamp` | fecha y hora | Hora del evento, con huso horario (`-05:00`) |
| `meter_reading` | decimal | Tarifa acumulada |
| `meter_increment` | decimal | Aumento de la tarifa en este punto |
| `ride_status` | texto | `pickup`, `enroute` o `dropoff` |
| `passenger_count` | entero | Cantidad de pasajeros |

### 1.2 Mediciones

| Medición | Valor | Evidencia |
|---|---|---|
| Mensajes analizados | 486.115 | `paso08_06_duplicados.png` |
| Segundos completos medidos | 676 (11,3 minutos) | `paso08_03_volumen_por_segundo.png` |
| Mensajes por segundo (mínimo / promedio / máximo) | 453 / 718 / 1.152 | `paso08_03_volumen_por_segundo.png` |
| MB por segundo (promedio / máximo) | 0,188 / 0,301 | `paso08_03_volumen_por_segundo.png` |
| Tamaño promedio del mensaje | 262 bytes | `paso08_03_volumen_por_segundo.png` |
| `enroute` / `pickup` / `dropoff` | 99,69 % / 0,17 % / 0,14 % | `paso08_04_reparto_por_estado.png` |
| Retraso entre evento y publicación (p50 / p95 / p99) | 5 / 18 / 115 ms | `paso08_05_retraso_publicacion.png` |
| Retraso máximo | 37,4 s | `paso08_05_retraso_publicacion.png` |

Las consultas están en `tfi/sql/muestra/` y las capturas en `tfi/evidencias/`.

### 1.3 Anomalías

| Anomalía | Cantidad | Qué hacemos |
|---|---|---|
| Mensajes duplicados | 64 | Se eliminan en el pipeline |
| Eventos desordenados dentro de un viaje | 167 (0,034 %) | Se ordenan por la hora del evento, no por la de llegada |
| Cantidad de pasajeros fuera de 1 a 6 | 156 (0,032 %) | Se controlan con una regla de calidad |
| Coordenadas fuera de Nueva York | 0 | Se validan igual |
| Tarifas negativas | 0 | Se validan igual |
| Estados desconocidos o campos nulos | 0 | Se validan igual |

### 1.4 Conclusiones

- **El volumen medido es menor que el de la consigna**, que indica entre 2.000 y 2.500 mensajes por segundo. El máximo observado fue 1.152. La muestra cubre un solo momento del día, así que el pipeline tiene que poder escalar si el volumen sube.
- **Guardar en plata solo `pickup` y `dropoff` descarta el 99,69 % de los mensajes.** Quedan unas 133 filas por minuto, contra unos 43.000 mensajes por minuto de entrada.
- **Casi todo llega a tiempo, pero no todo.** El 99 % llega en 115 ms o menos, y el peor caso tardó 37,4 s.

## 2. Preguntas de negocio

| N.º | Pregunta | Dónde se responde |
|---|---|---|
| P1 | ¿Cuántos viajes hay en curso y cuántos pasajeros se transportan, minuto a minuto? | `taxi_oro.metricas_minuto` |
| P2 | ¿Cuánto se factura por minuto y cuánto se acumuló en la hora en curso? | `taxi_oro.metricas_minuto` |
| P3 | ¿Cuál es la duración y la tarifa promedio de los viajes según la zona de origen? | `taxi_oro.viajes` y `taxi_oro.viajes_zona` |

## 3. Requerimientos no funcionales

| N.º | Requerimiento | Valor | Cómo se mide |
|---|---|---|---|
| R1 | Latencia de punta a punta, resultado parcial | Menos de 30 s | Hora de escritura en oro menos hora del evento más reciente incluido |
| R2 | Latencia de punta a punta, resultado definitivo | Menos de 2 min desde el cierre de la ventana | Hora de escritura en oro menos fin de la ventana |
| R3 | Frescura del tablero | Hasta 2 min | Hora actual menos hora del último dato mostrado |
| R4 | Tolerancia a datos tardíos | 1 min | Contador de mensajes tardíos del pipeline |
| R5 | Capacidad de procesamiento | 2.500 mensajes por segundo | Mensajes pendientes en Pub/Sub, sin crecimiento sostenido |
| R6 | Disponibilidad | 99 % de los minutos de operación con datos en oro | Minutos con datos sobre minutos esperados |
| R7 | Retención por capa | Bronce 7 días, errores 14 días, plata 30 días, oro hasta la defensa | Regla de ciclo de vida del bucket y vencimiento de particiones |
| R8 | Costo máximo | USD 1,50 por hora de operación | Exportación de facturación a BigQuery |

### Justificación de los valores

- **R4:** el retraso máximo observado fue 37,4 s. Un minuto lo cubre y permite cumplir R2.
- **R5:** es el valor más alto que indica la consigna, y más del doble del máximo medido.
- **R6:** en la corrida de 24 horas hay 1.440 minutos, así que el 99 % permite hasta 14 minutos sin datos.
- **R7:** con el volumen medido, bronce recibe unos 16 GB por día de operación continua. Siete días alcanzan para reprocesar sin acumular costo.
- **R8:** es un valor inicial. Se revisa con el costo real de las primeras horas de operación.

## 4. Cumplimiento medido

Corrida continua de 24 horas, del 19/12/2026 a las 22:00 al 20/12/2026 a las 22:00
(hora de Argentina), con el job `taxi-etl` encendido sin reinicios. En ese período
el pipeline procesó 170 millones de mensajes.

| N.º | Requerimiento | Medido | Cumple | Cómo se midió |
|---|---|---|---|---|
| R1 | Resultado parcial en menos de 30 s | p50 1,8 s · p95 5,3 s · máximo 6,3 s | Sí | `sql/control/07_latencia_oro.sql` |
| R2 | Resultado definitivo en menos de 2 min | p95 37,9 s · máximo 118,6 s | Sí | `sql/control/10_slo_24h.sql` |
| R3 | Frescura del tablero de hasta 2 min | 0,2 a 0,3 min con el pipeline encendido | Sí | Indicador «Minutos desde el último dato» del tablero |
| R4 | Tolerancia a datos tardíos de 1 min | Las correcciones dentro del minuto llegan a oro; las posteriores se cuentan y se descartan | Sí | `despliegue/probar_tardios.sh` y `sql/control/08_tardios.sql` |
| R5 | 2.500 mensajes por segundo | 3.059 por segundo sostenidos durante una hora, sin acumulación en Pub/Sub. Pico de 3.158 | Sí | `sql/control/12_costo_por_hora.sql` |
| R6 | 99 % de los minutos con datos en oro | 1.440 de 1.440 minutos (100 %). Presupuesto de error consumido: 0 de 14 minutos | Sí | `sql/control/10_slo_24h.sql` |
| R7 | Retención por capa | Regla de ciclo de vida en el bucket y vencimiento de particiones en las tablas | Sí | `despliegue/desplegar.sh` y `sql/01_tablas.sql` |
| R8 | USD 1,50 por hora como máximo | Entre USD 0,75 y 1,04 por hora. Cerca de USD 0,10 por millón de mensajes | Sí | `sql/control/12_costo_por_hora.sql` |

### Observaciones

- **El margen de R2 es chico en el pico.** Con 3.000 mensajes por segundo un minuto
  cerró a los 118,6 s, contra un límite de 120 s. Los dos workers trabajan con la CPU
  cerca del 100 %. Con más tráfico haría falta un tercer worker, que sigue entrando
  en el límite de costo.
- **El volumen real superó al de la muestra.** La muestra del 15/12 dio un máximo de
  1.152 mensajes por segundo; en la corrida se llegó a 3.158.
- **Las pruebas de falla quedaron fuera de este período.** Se hicieron antes, el 19/12
  entre las 20:46 y las 21:53, y consumieron 26 minutos fuera del objetivo. Están en
  `postmortems/`.
