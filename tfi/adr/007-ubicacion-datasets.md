# ADR 007 · Ubicación de los datasets de BigQuery

- **Estado:** propuesta
- **Fecha:** 15/12/2026

## Contexto

La consigna fija la región `us-central1` para el proyecto. También propone enriquecer la capa oro con las zonas de taxi del dataset público `bigquery-public-data.new_york_taxi_trips`, que está en la ubicación `US`.

BigQuery trata a `US` y `us-central1` como ubicaciones distintas, y una consulta común no puede unir tablas de ubicaciones distintas. Con nuestros datasets en `us-central1`, el cruce con las zonas fallaría.

Además, la ubicación de un dataset no se puede cambiar después de crearlo, así que hay que decidirla al principio.

## Decisión

- **En `us-central1`:** Dataflow, el bucket de Cloud Storage, Workflows, Cloud Scheduler y Artifact Registry.
- **En `US`:** todos los datasets de BigQuery (`taxi_bronce`, `taxi_plata`, `taxi_oro`, `taxi_calidad` y `facturacion`).
- **Sin región:** Pub/Sub, cuyos tópicos y suscripciones son recursos globales.

## Motivos

1. **Cruce con las zonas de taxi.** Permite unir nuestras tablas con el dataset público directamente, sin copias.
2. **Historial de facturación.** Si el dataset de exportación está en `US`, Google carga también los gastos desde el comienzo del mes anterior. En una región única solo registra desde la activación.
3. **Costos junto a métricas técnicas.** La consigna 8 pide mostrarlos juntos. Con `facturacion` y `taxi_oro` en la misma ubicación, se pueden unir en una consulta.

## Alternativas consideradas

| Alternativa | Por qué no |
|---|---|
| Todo en `us-central1`, copiando la tabla de zonas | Cumple la consigna al pie de la letra, pero suma un paso de copia entre ubicaciones y pierde el historial de facturación. Es el plan B. |
| Consultas globales de BigQuery, que unen ubicaciones distintas | Están en versión preliminar, tienen más latencia y cobran la copia de datos entre ubicaciones. |
| Solo `facturacion` en `US` y el resto en `us-central1` | No resuelve el cruce con las zonas ni permite unir costos y métricas. |

## Consecuencias

- Nos apartamos de la letra de la consigna en un solo componente, BigQuery. El procesamiento sigue en `us-central1`.
- Con `US`, BigQuery elige dónde guardar los datos entre `us-central1`, `us-west1` y `us-central2`. Siguen en Estados Unidos, pero no controlamos en cuál de las tres.
- **No ganamos disponibilidad.** `US` no replica los datos entre regiones, así que no lo usamos como argumento de tolerancia a fallas.
- Todo dataset nuevo se crea con `--location=US`, y las consultas que lance la orquestación deben indicar esa ubicación.
- Queda por confirmar en la facturación real si escribir desde Dataflow en `us-central1` hacia `US` genera algún cargo de red.

## Evidencia

El 16/12/2026 se confirmó que el dataset público está en `US`. La captura es `tfi/evidencias/paso10_infraestructura.png`.

```text
bq show --format=prettyjson bigquery-public-data:new_york_taxi_trips | grep '"location"'
  "location": "US",
```

## Fuentes

- Ubicaciones de BigQuery: <https://cloud.google.com/bigquery/docs/locations>
- Exportación de facturación: <https://cloud.google.com/billing/docs/how-to/export-data-bigquery>
- Consultas globales: <https://cloud.google.com/bigquery/docs/global-queries>
