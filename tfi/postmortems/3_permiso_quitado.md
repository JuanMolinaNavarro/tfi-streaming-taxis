# Postmortem 3 · La cuenta de servicio perdió el permiso de escribir en BigQuery

| | |
|---|---|
| Fecha | Sábado 19/12/2026, 21:39 a 21:53 (hora de Argentina) |
| Tipo | Falla provocada: se quitó `roles/bigquery.dataEditor` a `sa-dataflow` |
| Duración del impacto | 9 minutos de oro fuera del objetivo; pérdida parcial de filas durante 14 minutos |
| Tiempo de detección | 1 min 14 s |
| Tiempo de recuperación | 8 min 47 s hasta el primer minuto a tiempo; 13 min 57 s hasta el último error |
| Detectado por | Alerta «Errores en los workers de Dataflow» |

## Resumen

Sin el permiso, BigQuery rechazó las escrituras del pipeline. El job no se frenó ni
reintentó: descartó las filas y siguió. Como no hubo acumulación ni atraso, las
alertas de Pub/Sub y de frescura no se enteraron. Avisó la alerta de errores de
los workers, que se había agregado ese mismo día al encontrar este comportamiento
en el código de Beam. Es la única de las tres fallas con pérdida de datos en plata
y oro. Los mensajes siguen en bronce y desde ahí se repara.

## Línea de tiempo

| Hora | Hecho |
|---|---|
| 21:39:13 | Se ejecuta `falla.sh quitar-permiso` |
| 21:40:00 | Primer error: `Permission bigquery.tables.updateData denied ... Will not retry` |
| 21:40:27 | Llega el correo «Errores en los workers de Dataflow» |
| 21:46:41 | Se ejecuta `falla.sh devolver-permiso` |
| 21:48 | Primer minuto de oro que vuelve a cerrar a tiempo (34 s) |
| 21:50:08 | Se comprueba que el tablero dice «Al día» |
| 21:53:10 | Último error. Fueron bajando: 56 a las 21:50, 22, 6 y 1 |

## Impacto

- **Errores registrados:** 2.361, todos con motivo `Forbidden`. Cada uno es un lote rechazado.
- **Oro por minuto:** 9 minutos fuera del objetivo, de 21:39 a 21:47.
  - Seis no tienen ninguna fila: 21:40, 21:41 y 21:43 a 21:46.
  - El de las 21:42 tiene un resultado parcial: 36.832 mensajes de 61.562.
  - Los de las 21:39 y 21:47 están completos, pero sin el resultado definitivo a tiempo.
  - En total, oro dejó de contar 390.972 mensajes que sí están en bronce.
- **Plata:** faltan 1.484 filas de 2.736 (54 %), en los minutos 21:39 a 21:51.
- **Viajes:** entre las 21:40 y las 21:48 llegaron 114 filas. Lo normal son unas
  90 por minuto.
- **Bronce:** sin impacto. Pub/Sub escribe en el bucket sin pasar por Dataflow.
- **Métricas de atraso:** no se movieron. La frescura se mantuvo entre 33 y 39 s y
  la cola de `sub-taxi`, entre 1.077 y 4.156 mensajes.

## Causa

El pipeline escribe en BigQuery con la estrategia `RETRY_ON_TRANSIENT_ERROR`. Para
Beam, la respuesta «Forbidden» no es transitoria: no reintenta y manda las filas a
una salida de fallidas que el pipeline no usa. El resultado es una pérdida
silenciosa: el job figura sano y al día.

Dos cosas que mostró la prueba y no estaban previstas:

- **El permiso no se corta ni vuelve de golpe.** Durante la falla, algunas
  escrituras pasaron igual. Y después de devolverlo, BigQuery siguió rechazando una
  parte durante 6 min 29 s.
- **Las tablas se recuperan en momentos distintos.** Oro por minuto volvió a las
  21:48, plata a las 21:52 y viajes a las 21:53.

## Qué funcionó y qué no

- Funcionó: la detección en 74 segundos, por una alerta que lee registros.
- Funcionó: la arquitectura por capas. Bronce no depende de Dataflow ni de sus permisos.
- No funcionó: el pipeline pierde filas sin frenarse.
- No funcionó: sin la alerta de errores, la falla se habría visto recién en el
  control de calidad de la hora siguiente.

## Acciones

| Acción | Tipo | Estado |
|---|---|---|
| Rehacer el período de 21:38 a 21:54 desde bronce | Recuperar | Hecho el 20/12: 1.020.265 mensajes leídos, 7 minutos de oro corregidos y 3.413 filas de plata reescritas. Plata y oro coinciden con bronce |
| Guardar las filas que BigQuery rechaza en lugar de descartarlas, o reintentar siempre los errores de permisos | Prevenir | Propuesta. Reintentar siempre frena todo el pipeline ante una sola fila mala: hay que probarlo antes |
| Dar por terminada una falla de permisos con el último error del registro, no con el comando que lo devuelve | Recuperar | Hecho en este postmortem |
| Alerta sobre cualquier error de un worker | Detectar | Hecho antes de la prueba |
