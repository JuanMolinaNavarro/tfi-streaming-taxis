# Postmortem 2 · Ráfaga de mensajes inválidos

| | |
|---|---|
| Fecha | Sábado 19/12/2026, 21:21 a 21:39 (hora de Argentina) |
| Tipo | Falla provocada: 20.000 mensajes rotos publicados en el tópico de pruebas |
| Duración del impacto | 1 minuto de datos fuera del objetivo |
| Tiempo de detección | 10 min 42 s |
| Tiempo de recuperación | No hizo falta intervenir. La alerta se cerró a los 17 min 5 s |
| Detectado por | Alerta «Tasa de errores del pipeline» |

## Resumen

Se publicaron 20.000 mensajes inválidos en 4 segundos, cerca del 7 % del tráfico de
esos 5 minutos. El pipeline los rechazó todos, los guardó en `taxi_bronce.errores`
con su motivo y siguió procesando los mensajes válidos. La alerta avisó, pero tarde:
casi 11 minutos después.

## Línea de tiempo

| Hora | Hecho |
|---|---|
| 21:21:58 | Empieza la publicación (`falla.sh invalidos`) |
| 21:22:02 | Termina la publicación |
| 21:22:02 a 21:22:38 | El pipeline rechaza y guarda los 20.000 mensajes |
| 21:24 | La cola de `sub-taxi` sube un minuto a 23.926 mensajes y vuelve a 3.336 |
| 21:32:40 | Llega el correo «Tasa de errores del pipeline» |
| 21:39:03 | Llega el correo de cierre |

## Impacto

- **Mensajes rechazados:** 20.000 de 20.000. Entre 3.333 y 3.334 por cada uno de los
  seis motivos: JSON inválido, campo faltante, tipo inválido, estado desconocido,
  fuera de Nueva York y valor negativo.
- **Mensajes válidos afectados:** ninguno.
- **Minutos fuera del objetivo:** 1. El minuto de las 21:21 cerró a los 143 s (el
  límite es 120 s) y el de las 21:22, a los 84 s. Lo normal son 30 a 35 s.
- **Frescura de datos:** subió a 139 s durante un minuto.

## Causa

La ráfaga en sí no rompe nada: la validación está antes de cualquier escritura en
plata u oro. El atraso del minuto de las 21:21 es un efecto secundario. La
explicación más probable, sin confirmar, es que el tópico de pruebas casi nunca
tiene mensajes y, al recibir de golpe 20.000 con la misma hora, Dataflow demoró
el avance de la marca de agua hasta asegurarse de que no venían más.

## Qué funcionó y qué no

- Funcionó: el 100 % de los inválidos quedó guardado con su motivo y el mensaje original.
- Funcionó: el registro estructurado anota una muestra (5 rechazos por lote) y no
  se inundó con 20.000 líneas.
- No funcionó: la detección tardó 10 min 42 s. La alerta usa un contador de
  Dataflow, que llega a Monitoring con 5 o 6 minutos de demora, y lo mira en una
  ventana de 5 minutos.
- No funcionó: un tópico de pruebas en el mismo job puede atrasar los datos reales.

## Acciones

| Acción | Tipo | Estado |
|---|---|---|
| Alertar sobre los registros `rechazo` en lugar del contador, para avisar en 1 o 2 minutos | Detectar | Propuesta |
| Subir el umbral de 1 % a 5 %: con poco tráfico, una ráfaga normal del flujo superaba el 1 % | Detectar | Hecho antes de la prueba |
| Sacar la suscripción de pruebas del job de producción | Prevenir | Propuesta |
