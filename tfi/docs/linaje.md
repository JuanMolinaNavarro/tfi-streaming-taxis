# Linaje de los datos

De dónde sale cada tabla y qué proceso la escribe. Una parte la registra Dataplex
sola y el resto se documenta a mano, como pide la consigna 8.

## Recorrido completo

```mermaid
flowchart LR
  T[Tópico público<br>taxirides-realtime] --> SB[sub-bronce]
  T --> ST[sub-taxi]
  P[Tópico taxi-pruebas] --> SP[sub-pruebas]
  SB --> B[(Bucket bronce/<br>archivos .jsonl)]
  ST --> DF[[Dataflow<br>taxi-etl]]
  SP --> DF
  DF --> E[(taxi_bronce.errores)]
  DF --> PL[(taxi_plata.eventos_viaje)]
  DF --> MM[(taxi_oro.metricas_minuto)]
  DF --> V[(taxi_oro.viajes)]
  MM --> VMM[v_metricas_minuto]
  VMM --> MH[(taxi_oro.metricas_hora)]
  PL --> MH
  V --> VZ[(taxi_oro.viajes_zona)]
  Z[(Zonas de taxi<br>dataset público)] --> VZ
  E --> R[(taxi_calidad.resultados)]
  PL --> R
  VMM --> R
  V --> R
  VMM --> TM[v_tablero_minutos] --> TA[v_tablero_ahora]
  VZ --> TZ[v_tablero_zonas]
  TM --> L[Looker Studio]
  TA --> L
  TZ --> L
  B -. reproceso .-> PL
  B -. reproceso .-> MM
  B -. reproceso .-> V
```

## Lo que registra Dataplex

La API Data Lineage está habilitada en el proyecto. Registra sola el linaje de los
jobs de BigQuery: las consultas que escriben una tabla y las vistas.

| Destino | Orígenes registrados | Proceso |
|---|---|---|
| `taxi_oro.v_metricas_minuto` | `taxi_oro.metricas_minuto` | vista |
| `taxi_oro.v_tablero_minutos` | `taxi_oro.v_metricas_minuto` | vista |
| `taxi_oro.metricas_hora` | `taxi_oro.v_metricas_minuto`, `taxi_plata.eventos_viaje` | `taxi_oro.calcular_horas` |
| `taxi_oro.viajes_zona` | `taxi_oro.viajes`, zonas del dataset público | `taxi_oro.calcular_zonas` |
| `taxi_calidad.resultados` | `taxi_bronce.errores`, `taxi_plata.eventos_viaje`, `taxi_oro.v_metricas_minuto`, `taxi_oro.viajes` | `taxi_calidad.controlar` |

Se ve en BigQuery: abrir la tabla y elegir la pestaña **Linaje**.

## Lo que se documenta a mano

Dataplex no ve estos tramos, así que el linaje es esta tabla y el código que se indica.

| Tramo | Por qué no se registra | Dónde está definido |
|---|---|---|
| Tópico público → `sub-bronce` → archivos del bucket | Pub/Sub escribe directo en Cloud Storage | `orquestacion/encender.yaml` |
| `sub-taxi` y `sub-pruebas` → Dataflow → `errores`, `eventos_viaje`, `metricas_minuto`, `viajes` | El job escribe con inserciones por streaming, que no son jobs de BigQuery | `beam/pipeline.py` |
| Bucket de bronce → `eventos_viaje`, `metricas_minuto`, `viajes` (reproceso) | El procedimiento usa una transacción | `sql/05_reproceso.sql` |
| Vistas del tablero → Looker Studio | Es una herramienta externa | `sql/06_tablero.sql` |

Reglas de transformación de cada tramo:

- **Validación** (`Validar`): un mensaje pasa a plata si es JSON, tiene todos los campos con
  su tipo, el estado es conocido, cae dentro de Nueva York y no tiene valores negativos.
  Si no, va a `taxi_bronce.errores` con el motivo y el mensaje original.
- **Duplicados** (`Deduplicar`): si un evento llega repetido, solo pasa la primera aparición.
- **Minuto** (`MetricasMinuto`): ventanas fijas de un minuto por hora del evento, con
  adelantos cada 15 segundos y un minuto de tolerancia para datos tardíos.
- **Viajes** (`ResumenViajes`): ventanas de sesión por `ride_id`.
