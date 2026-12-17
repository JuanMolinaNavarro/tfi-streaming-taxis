# ADR 003 · Ventanas, retraso permitido y disparadores

- **Estado:** propuesta
- **Fecha:** 17/12/2026

## Contexto

Oro necesita dos resultados distintos: métricas por minuto de toda la flota y un resumen por viaje. Los dos dependen de la hora en que ocurrió cada evento, no de la hora en que llegó.

Mediciones que condicionan la decisión:

| Medición | Valor |
|---|---|
| Retraso máximo entre evento y publicación (muestra del 15/12) | 37,4 s |
| Atraso normal de la marca de agua en Dataflow | 25 a 41 s |
| Duración de los viajes (p50, p95 y p99) | 10,6, 33,9 y 56,4 min |
| Viajes de más de 1 hora | 167 de 24.142 (0,7 %) |
| Viajes de más de 2 horas | 1 de 24.142 |

La duración se calculó con el número de orden del último punto y el ritmo de cada viaje. En 659 viajes de los que teníamos el inicio y el fin, el cálculo coincidió con la duración real.

## Decisión

**Métricas por minuto**

| Parámetro | Valor |
|---|---|
| Ventana | Fija, de 60 segundos |
| Adelantos | Cada 15 segundos |
| Resultado definitivo | Cuando la marca de agua pasa el fin del minuto |
| Retraso permitido | 60 segundos, con una corrección por cada dato tardío |
| Acumulación | Cada resultado trae el total y reemplaza al anterior |

**Resumen por viaje**

| Parámetro | Valor |
|---|---|
| Ventana | De sesión, por `ride_id` |
| Pausa que la cierra | 2 horas |
| Eventos que usa | Solo `pickup` y `dropoff` |
| Cuándo sale | Apenas están los dos extremos. Si falta uno, al cerrarse la sesión, como `sin_fin` o `sin_inicio` |

## Motivos

1. **60 segundos** es lo que piden la consigna y las preguntas de negocio P1 y P2.
2. **Adelantos cada 15 segundos** para cumplir R1 (un resultado parcial en menos de 30 s). Esperar solo el definitivo daría unos 33 s después de cerrado el minuto.
3. **60 segundos de retraso permitido** cubre el máximo medido, 37,4 s. El límite de R2 es de 2 minutos.
4. **Acumular** simplifica la lectura. La vista `v_metricas_minuto` toma la última fila de cada minuto, sin sumar parciales.
5. **Solo los extremos en la sesión.** Dataflow abre un lote de trabajo por clave. Agrupar todos los puntos por viaje repetiría el problema que tuvimos al deduplicar con una clave por evento.
6. **Dos horas de pausa.** Como la sesión ve solo el inicio y el fin, la pausa tiene que ser más larga que el viaje. Empezamos con una hora y un viaje de 61 minutos quedó partido en dos filas.

## Alternativas consideradas

| Alternativa | Por qué no |
|---|---|
| Ventanas deslizantes | Cada evento entra en varias ventanas y multiplica el trabajo. Ninguna pregunta las necesita |
| Solo el resultado definitivo | No cumple R1 |
| Retraso permitido de 10 minutos | Mantiene más ventanas abiertas para casi ningún dato |
| Descartar todo lo tardío | Se perderían mensajes reales: en un minuto llegaron 33 |
| Sesión con todos los puntos y pausa corta | Detecta antes un viaje cortado, pero usa miles de claves activas con muy poco trabajo cada una |
| Pausa de 1 hora | Parte en dos el 0,7 % de los viajes |

## Consecuencias

- **Oro guarda varias filas por minuto.** Los 75 minutos de la corrida dejaron 440 filas. El tablero tiene que leer la vista, no la tabla.
- **Un dato que llega después del margen no cambia oro.** Queda en plata, si es un inicio o un fin, y en bronce. Se cuenta en `droppedDueToLateness`.
- **Cada minuto tiene una última fila `tardio`** al vencer el margen, aunque no haya cambios. Un dato tardío se reconoce porque cambia el total.
- **Los viajes incompletos se conocen 2 horas después**, o al apagar el pipeline.
- **Cada corrida parte viajes.** Los que están en curso al encender o al apagar salen como `sin_inicio` o `sin_fin`.
- **El cambio de 1 a 2 horas tiene una prueba automática**, pero todavía no corrió en Dataflow.

## Resultados de la corrida del 17/12

Entre las 19:59 y las 21:04 UTC:

| Requerimiento | Resultado |
|---|---|
| R1, menos de 30 s | Lo cumple el 95,2 % de los adelantos. Mediana 2,3 s, máximo 39,2 s |
| R2, menos de 120 s | Lo cumplen 65 de 66 minutos. Mediana 33,1 s, máximo 135,5 s |

El minuto que no cumplió R2 coincide con la prueba de datos atrasados. La causa más probable es que el evento viejo haya frenado la marca de agua.

**Qué pasa con los datos tardíos**

| Evento | Atraso al llegar | Total definitivo | Total final | Resultado |
|---|---|---|---|---|
| `prueba-dentro` | 83 s | 146.235 | 146.269 | Se corrigió. Suma la prueba y 33 mensajes reales |
| `prueba-fuera` | 324 s | 147.447 | 147.447 | Se descartó de oro |

El primero entra aunque tenga más de 60 s de atraso, porque el margen se cuenta desde el fin del minuto y según la marca de agua.

## Evidencia

- `tfi/evidencias/etapa3_04_envio_datos_tardios.png` y `etapa3_05_control_datos_tardios.png`
- `tfi/evidencias/etapa3_06_latencia_r1_r2.png` (medición parcial, de 30 minutos)
- `tfi/evidencias/etapa3_14_contadores_2.png`, con `droppedDueToLateness` en 1
- Pruebas automáticas: clase `CapaOro` de `tfi/beam/test_pipeline.py`

## Fuentes

- Ventanas y disparadores en Beam: <https://beam.apache.org/documentation/programming-guide/#windowing>
