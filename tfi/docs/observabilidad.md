# Observabilidad

Qué se mide, con qué umbral y por qué. Todo se crea con `despliegue/observar.sh`
a partir de los archivos de `observabilidad/`.

## Tablero de Cloud Monitoring

`observabilidad/tablero.json` · «TFI · Pipeline de taxis»

| Servicio | Gráfico | Métrica |
|---|---|---|
| Pub/Sub | Mensajes pendientes por suscripción | `subscription/num_undelivered_messages` |
| Pub/Sub | Antigüedad del mensaje sin confirmar más viejo | `subscription/oldest_unacked_message_age` |
| Dataflow | Retraso del sistema | `job/system_lag` |
| Dataflow | Frescura de datos | `job/data_watermark_age` |
| Dataflow | Rendimiento (mensajes leídos por segundo) | `job/elements_produced_count` |
| Dataflow | CPU de los workers | `instance/cpu/utilization` |
| Dataflow | Errores y avisos en los registros | `log_entry_count` |
| Pipeline | Mensajes rechazados y tasa de rechazo | contadores `invalidos` y `validos` de Beam |
| BigQuery | Errores registrados | `log_entry_count` con severidad ERROR |
| BigQuery | Bytes procesados por las consultas | `query/statement_scanned_bytes_billed` |
| BigQuery | Bytes escritos por tabla | `storage/uploaded_bytes` (llega con horas de demora) |
| Registros | Registros estructurados del pipeline y de la orquestación | Cloud Logging |

## Registros estructurados

El pipeline escribe una línea JSON por evento (`beam/pipeline.py`, función `registrar`).
En Cloud Logging queda en `jsonPayload.message`, junto al job, el worker y el paso.

| Evento | Severidad | Campos | Cuándo |
|---|---|---|---|
| `rechazo` | WARNING | motivo, detalle | Un mensaje no pasa la validación. Hasta 5 por lote: todos van a `taxi_bronce.errores` |
| `minuto_cerrado` | INFO | ventana, mensajes, viajes_en_curso, retraso_s | Sale el resultado definitivo de un minuto |
| `datos_tardios` | WARNING | ventana, mensajes | Llegan eventos de un minuto ya cerrado |

La orquestación registra `encender`, `apagar`, `lotes` y `control_de_calidad` en `jsonPayload.accion`.

Consulta para verlos:

```text
resource.type="dataflow_step" resource.labels.job_name="taxi-etl" jsonPayload.message:"evento"
```

## Alertas

Todas avisan por correo al canal «Correo TFI». Cada una trae en el correo qué revisar.

| Alerta | Condición | Valor normal medido |
|---|---|---|
| Acumulación creciente en Pub/Sub | El mensaje más viejo de `sub-taxi` espera más de 120 s durante 2 min | 1 a 5 s |
| Job de Dataflow detenido o fallido | Registro de cancelación o de error en los mensajes del job | ninguno |
| Tasa de errores del pipeline | Más del 5 % de mensajes rechazados en 5 min | menos del 0,3 %, con ráfagas de hasta 1,5 % |
| Datos atrasados en Dataflow | Frescura de datos mayor a 120 s durante 1 min | 29 a 41 s |
| Control de calidad con fallas | El flujo `lotes` registra un control fuera de rango | ninguno |
| Errores en los workers de Dataflow | Cualquier registro de error de un worker | ninguno |
| Gasto por encima del presupuesto | Presupuesto de facturación al 50, 90 y 100 % | — |

El apagado normal drena el job y no dispara la alerta de job detenido.
Dataflow publica sus métricas con 5 o 6 minutos de demora, así que las alertas que
dependen de ellas (tasa de errores y datos atrasados) avisan con esa demora. Las de
Pub/Sub tardan 1 o 2 minutos y las que leen registros, menos de 2.
La de presupuesto se configura en Facturación, no en Monitoring.

## Objetivos de nivel de servicio

Servicio «Pipeline taxi-etl» en Cloud Monitoring. Los dos se evalúan por minuto
sobre las últimas 24 horas.

| SLO | Un minuto es bueno si | Objetivo | Presupuesto de error |
|---|---|---|---|
| Frescura | la frescura de datos de Dataflow promedia 120 s o menos | 99 % | 14 minutos por día |
| Consumo | el mensaje más viejo de `sub-taxi` espera 60 s o menos | 99 % | 14 minutos por día |

El primero sigue el requerimiento R6. Se contrasta con los datos de oro con
`sql/control/10_slo_24h.sql`, que cuenta los minutos con resultado definitivo a
menos de 2 minutos del cierre.

## Frescura, volumen y costo en BigQuery

`sql/07_observabilidad.sql`

- `taxi_calidad.v_minutos`: por minuto, el retraso de extremo a extremo y los
  mensajes recibidos frente a los esperados (promedio de la media hora anterior).
- `taxi_calidad.v_costo_hora`: por hora, el costo de la exportación de facturación
  junto a los mensajes, los minutos a tiempo y el retraso p95.
