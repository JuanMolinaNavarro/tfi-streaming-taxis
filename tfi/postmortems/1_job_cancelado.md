# Postmortem 1 · Job de Dataflow cancelado

| | |
|---|---|
| Fecha | Sábado 19/12/2026, 20:46 a 21:04 (hora de Argentina) |
| Tipo | Falla provocada: se canceló el job `taxi-etl` sin drenarlo |
| Duración del impacto | 16 minutos de datos fuera del objetivo |
| Tiempo de detección | 48 segundos |
| Tiempo de recuperación | 17 min 10 s desde la falla; 5 min 50 s desde que se ordenó recuperar |
| Detectado por | Alerta «Job de Dataflow detenido o fallido» |

## Resumen

Se canceló el job de streaming para simular una caída. La alerta por registros avisó
en menos de un minuto. Pub/Sub retuvo los mensajes mientras no hubo job, y el job
nuevo los procesó todos al arrancar. Pub/Sub no perdió nada y no hubo duplicados
en plata, pero 16 minutos de oro quedaron fuera del objetivo, más que el
presupuesto de error de un día entero. En uno de ellos el job cancelado se llevó
12.446 mensajes que ya había leído y no llegó a contar.

## Línea de tiempo

| Hora | Hecho |
|---|---|
| 20:46:56 | Se ejecuta `falla.sh cancelar` |
| 20:47:21 | Dataflow registra `Cancel request is committed` |
| 20:47:44 | Llega el correo «Job de Dataflow detenido o fallido» |
| 20:48:05 | Se apagan los workers |
| 20:56:49 | Llega el correo «Acumulación creciente en Pub/Sub» |
| 20:58:16 | Se ejecuta `falla.sh recuperar` (flujo `encender`) |
| 20:59:39 | Arrancan los workers del job nuevo |
| 21:02 | Pico de la cola: 547.254 mensajes pendientes, el más viejo con 791 s |
| 21:04:06 | El job nuevo cierra todos los minutos atrasados |
| 21:04 | Cola normal: 4.108 pendientes, 26 s el más viejo |
| 21:10:05 | Llega el correo de cierre de la alerta de acumulación |

La recuperación se demoró a propósito 11 minutos, para comprobar que también
avisaba la alerta de acumulación.

## Impacto

- **Minutos fuera del objetivo:** 16, de las 20:46 a las 21:01.
  - 14 llegaron completos pero tarde: entre 127 y 950 s de retraso (el límite es 120 s).
  - El de las 20:46 quedó sin resultado definitivo: el job se canceló antes de cerrarlo.
  - El de las 20:47 quedó incompleto: 23.729 mensajes en oro contra 36.175 en
    bronce. Faltan 12.446 (34 %): los que el job viejo ya había leído y no llegó a
    escribir.
- **Mensajes perdidos en Pub/Sub:** ninguno. Bronce tiene todos.
- **Plata:** faltan 2 filas del minuto 20:47. Sin duplicados (22 minutos revisados).
- **Resto de los minutos:** oro coincide con bronce mensaje por mensaje.
- **Frescura de datos:** llegó a 935 s durante la puesta al día.
- **Presupuesto de error:** 16 minutos consumidos sobre 14 disponibles por día (114 %).

## Causa

Cancelar un job descarta lo que tiene en memoria: las ventanas abiertas y los
mensajes ya confirmados a Pub/Sub que todavía no se habían escrito. El apagado
normal usa el drenado, que termina lo pendiente antes de parar.

## Qué funcionó y qué no

- Funcionó: la alerta por registros avisó en 48 s. La de acumulación avisó a los
  9 min 53 s, que es lo esperable: necesita que el mensaje más viejo supere los 120 s
  durante 2 minutos.
- Funcionó: la retención de 24 horas de la suscripción. El job nuevo retomó solo.
- Funcionó: la recuperación es un solo comando y tardó menos de 6 minutos.
- No funcionó: el minuto de la cancelación quedó incompleto en oro y nada lo marca
  como tal en el tablero.

## Acciones

| Acción | Tipo | Estado |
|---|---|---|
| Rehacer el período de 20:45 a 20:49 desde bronce | Recuperar | Hecho el 20/12: 144.796 mensajes leídos, 1 minuto de oro corregido y 335 filas de plata reescritas. Plata y oro coinciden con bronce |
| Encender el job solo desde la alerta de job detenido | Recuperar | Propuesta. Bajaría la recuperación de 17 a unos 7 minutos |
| Usar siempre el drenado para apagar; la cancelación queda para emergencias | Prevenir | Hecho: el flujo `apagar` drena y solo cancela si el drenado no termina |
