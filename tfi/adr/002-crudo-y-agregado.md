# ADR 002 · Qué se guarda crudo y qué se guarda agregado

- **Estado:** propuesta
- **Fecha:** 17/12/2026

## Contexto

El tópico publicó 718 mensajes por segundo en promedio en la muestra del 15/12, y 2.510 en el minuto más cargado del 17/12. Casi todos son posiciones intermedias: en la corrida del 17/12, el 99,5 % eran `enroute`.

La consigna pide guardar en plata solo el inicio y el fin de cada viaje, y en oro los agregados. Falta decidir qué hacer con el mensaje original: guardarlo todo, guardar una muestra o no guardarlo.

## Decisión

| Capa | Qué guarda | Dónde | Cuánto tiempo |
|---|---|---|---|
| Bronce | Todos los mensajes, tal como llegan | Cloud Storage, archivos `.jsonl` | 7 días |
| Bronce, errores | Mensajes rechazados, con su motivo | BigQuery, `taxi_bronce.errores` | 14 días |
| Plata | Solo `pickup` y `dropoff`, validados y sin duplicados | BigQuery, `taxi_plata.eventos_viaje` | 30 días |
| Oro | Métricas por minuto y un resumen por viaje | BigQuery, `taxi_oro` | Hasta la defensa |

Bronce lo escribe **Pub/Sub directamente**, con una suscripción de Cloud Storage (`sub-bronce`). No pasa por Dataflow.

## Motivos

1. **Reprocesar.** Los agregados no se pueden deshacer. Con el crudo se puede recalcular cualquier minuto si aparece un error en el pipeline.
2. **Comprobar que no se pierde nada.** Recalculamos cada minuto desde bronce y lo comparamos con plata y oro. En 71 de 72 minutos la diferencia fue 0. En el otro fue 1, por un evento de prueba que no pasa por bronce.
3. **Independencia.** Si el pipeline falla, el crudo se sigue guardando.
4. **No cargar a los workers.** Trabajan cerca del 98 % de CPU (ver [ADR 004](004-workers-dataflow.md)). Escribir el crudo desde Dataflow les sumaría trabajo.
5. **Plata chica.** De 10,1 millones de mensajes procesados quedaron 45.904 filas en plata. Las posiciones intermedias solo hacen falta para los agregados por minuto, que se calculan antes de descartarlas.

## Alternativas consideradas

| Alternativa | Por qué no |
|---|---|
| Guardar solo una muestra del crudo | Es más barato, pero no permite reprocesar ni comprobar pérdidas |
| Guardar el crudo en BigQuery con una suscripción de Pub/Sub | La entrega cuesta lo mismo (USD 50 por TiB). Preferimos archivos para un dato que casi no se consulta y que vence a los 7 días. La tabla externa `taxi_bronce.crudo` igual permite leerlos con SQL |
| Escribir el crudo desde Dataflow | Suma carga a los workers, y si el pipeline falla se pierde justo lo que hace falta para repararlo |
| Guardar también los `enroute` en plata | Unas 220 veces más filas, sin que ninguna pregunta de negocio las necesite |

## Consecuencias

- **Costo.** En 76 minutos bronce recibió 2,75 GB en 767 archivos. La entrega cuesta unos USD 0,12 y el almacenamiento, centavos. En 24 horas a ese ritmo serían unos 52 GB y USD 2,40 de entrega. Son estimaciones con precios de lista.
- **El borrado no es inmediato.** El bucket conserva 7 días más lo borrado, así que se paga hasta 14 días de almacenamiento.
- **Los archivos no están comprimidos.** Uno de 4 MB ocuparía 0,8 MB con gzip. Aceptamos el costo para poder leerlos directamente.
- **Bronce va unos minutos atrás.** Un archivo se ve recién cuando se cierra, cada 2 minutos. No sirve para consultas en vivo.
- **Bronce termina después que el pipeline.** Al apagar, el job deja de leer antes de que se borre `sub-bronce`. Esos últimos minutos quedan solo en el crudo.
- **Los eventos de prueba no llegan a bronce**, porque se publican en un tópico propio.

## Evidencia

- `tfi/evidencias/etapa3_07_bronce_contra_plata_y_oro.png`
- `tfi/evidencias/etapa3_15_archivos_de_bronce.png`
- Consulta: `tfi/sql/control/09_bronce_contra_oro.sql`

## Fuentes

- Suscripciones de Cloud Storage: <https://cloud.google.com/pubsub/docs/cloudstorage>
- Precios de Pub/Sub: <https://cloud.google.com/pubsub/pricing>
- Precios de Cloud Storage: <https://cloud.google.com/storage/pricing>
