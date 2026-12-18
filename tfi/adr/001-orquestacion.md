# ADR 001 · Herramienta de orquestación

- **Estado:** propuesta
- **Fecha:** 17/12/2026

## Contexto

Hay que automatizar cuatro cosas, y la consigna propone tres herramientas para hacerlo:

1. Encender y apagar el job de Dataflow en las ventanas de operación.
2. Transformaciones por lotes sobre oro: métricas por hora y viajes por zona.
3. Controles de calidad.
4. Reproceso de un período.

Son pocas tareas, casi todas en secuencia, y el proyecto funciona con crédito de prueba.

## Decisión

Usamos **Workflows con Cloud Scheduler**. La lógica de datos queda en procedimientos almacenados de BigQuery, y los flujos solo deciden cuándo y en qué orden se ejecutan.

| Flujo | Qué hace | Cuándo corre |
|---|---|---|
| `encender` | Crea las suscripciones y lanza Dataflow desde una plantilla. Espera a que arranque | Al abrir la ventana de operación |
| `apagar` | Drena el job, borra las suscripciones y lanza `lotes`. Si el drenado tarda más de 20 minutos, cancela el job | Al cerrar la ventana |
| `lotes` | Métricas por hora, viajes por zona y ocho controles de calidad | Cada hora, sobre las últimas 4 horas |
| `lotes` con `reprocesar` | Antes de lo anterior, rehace plata y oro desde bronce | A pedido, con un período |

## Comparación

| Criterio | Programación de Dataform | Workflows + Scheduler | Cloud Composer (Airflow) |
|---|---|---|---|
| **Enciende y apaga Dataflow** | No. Ejecuta SQL en BigQuery. Hace falta otra herramienta | Sí, llamando a la API | Sí, con operadores ya hechos |
| **Lotes en SQL** | Lo mejor de las tres: dependencias entre tablas y documentación | Sí, llamando a procedimientos | Sí |
| **Controles de calidad** | Incluidos (*assertions*) | Los escribimos en SQL | Los escribimos en SQL o con operadores |
| **Reproceso** | Manual, con variables | Un argumento del flujo | Incluido (*backfill*), con historial por fecha |
| **Complejidad** | Baja, pero solo cubre parte del trabajo | Baja: tres archivos YAML, sin servidores | Alta: hay que aprender Airflow y mantener un entorno |
| **Costo mensual estimado** | USD 0 la herramienta, más BigQuery | Menos de USD 1 | USD 344,88 |
| **Portabilidad** | Media: el SQL se puede llevar, el proyecto es de Dataform | Baja: el YAML solo funciona en Google Cloud | Alta: los DAG funcionan en cualquier Airflow |

### De dónde salen los costos

Composer y BigQuery salen de la calculadora oficial, consultada el 18/12/2026. Workflows y Cloud Scheduler no figuran en la calculadora, así que se calcularon con sus páginas oficiales de precios.

- **Workflows.** Medimos los pasos con una simulación: `encender` usa unos 28, `apagar` unos 72 y `lotes` 23. Con un encendido por día y lotes cada hora son unos 19.600 pasos por mes. Los primeros 5.000 son gratis y el resto cuesta USD 0,01 cada 1.000: unos USD 0,15. Las llamadas a las API de Google cuentan como pasos internos.
- **Cloud Scheduler.** Usamos tres trabajos, que entran en los tres gratuitos de cada cuenta de facturación.
- **Composer 3.** En la calculadora figura como *Managed Service for Apache Airflow (formerly Cloud Composer)*. Con el tipo *Managed Airflow (Gen 3)*, en Iowa, el entorno *Small*, 730 horas por mes y el resto de los valores por defecto, da **USD 344,88 por mes**. Es el entorno más chico y se paga todo el tiempo que existe, se use o no.
- **BigQuery** se paga igual con las tres. Con los datos actuales, cada corrida de `lotes` lee unos 85 MB. Son unos 60 GB por mes y el primer TiB es gratis: la calculadora, con el tipo *On-Demand*, la multirregión *United States* y 0,06 TiB consultados, da **USD 0**. Con el pipeline encendido todo el día sería más.

## Motivos

1. **Cubre las cuatro tareas con una sola herramienta.** Dataform no puede encender ni apagar Dataflow.
2. **Costo.** Composer costaría por mes más que todo el crédito de prueba (USD 300), para correr unas pocas tareas.
3. **Nada que mantener.** No hay servidores ni entornos que haya que crear y borrar.
4. **El punto débil es acotado.** La portabilidad es baja, pero la lógica está en SQL. Si hubiera que migrar, se reescriben tres archivos YAML.

## Consecuencias

- **Dataflow se lanza desde una plantilla clásica.** Workflows no ejecuta Python: usa un archivo que `orquestar.sh` genera desde `pipeline.py`. Si cambia el pipeline, hay que generarla de nuevo.
- **Todo se puede repetir.** `encender` no hace nada si ya hay un job, `apagar` acepta que no haya nada encendido y `lotes` reemplaza las horas que recalcula.
- **El reproceso pide que el período haya terminado hace 3 horas.** BigQuery no permite borrar filas insertadas en los últimos 30 minutos, y el resumen de un viaje puede escribirse 2 horas después.
- **El reproceso no borra historia.** En las métricas por minuto agrega una fila `reproceso`, que es la que toma la vista.
- **Solo se puede reprocesar lo que siga en bronce**, o sea 7 días.
- **Un flujo no tiene historial por fecha** como Airflow. Los reprocesos se anotan en `taxi_calidad.reprocesos`.

## Cuándo cambiaríamos de decisión

- A **Composer**, si hubiera decenas de flujos con dependencias entre sí, varios equipos o que correr en otra nube.
- A **Dataform** para los lotes, si las transformaciones en SQL crecieran. Se puede llamar desde Workflows, así que no obliga a cambiar el resto.

## Fuentes

- Calculadora oficial: <https://cloud.google.com/products/calculator>
- Precios de Workflows: <https://cloud.google.com/workflows/pricing>
- Precios de Cloud Scheduler: <https://cloud.google.com/scheduler/pricing>
- Precios de Composer: <https://cloud.google.com/composer/pricing>
- Programación de Dataform: <https://cloud.google.com/dataform/docs/schedule-runs>
- Restricciones al modificar filas recientes: <https://cloud.google.com/bigquery/docs/data-manipulation-language>
