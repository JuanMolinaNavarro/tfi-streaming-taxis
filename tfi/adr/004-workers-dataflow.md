# ADR 004 · Tipo de máquina y escalado de los workers

- **Estado:** propuesta
- **Fecha:** 17/12/2026

## Contexto

R5 pide procesar 2.500 mensajes por segundo y R8 limita el costo a USD 1,50 por hora. El tráfico cambia mucho según la hora: unos 750 mensajes por segundo en la noche del 16/12 y hasta 2.510 en la tarde del 17/12 (horas de Argentina).

Hicimos una corrida con cada configuración, siempre con máquinas `e2-standard-2` y Streaming Engine:

| | 16/12, autoescalado de 1 a 2 | 17/12, 2 workers fijos |
|---|---|---|
| Entrada | Unos 750 por segundo | 2.241 de promedio, 2.510 de máximo |
| CPU promedio | 94,7 % | 98,3 % |
| Latencia de plata, p50 y p95 | 9,4 y 15,9 s con 1 worker; 2,0 y 2,7 s con 2 | 2,5 y 9,8 s |
| Frenos de la marca de agua | 2, de hasta 254 s | 1, de 119 s, con otra causa probable |
| Capa oro | No | Sí |

## Decisión

- **Máquina:** `e2-standard-2` (2 vCPU y 8 GB).
- **Cantidad:** 2 workers fijos desde el arranque, sin autoescalado.
- **Streaming Engine:** activado.

```text
--machine_type=e2-standard-2 --num_workers=2 --max_num_workers=2 --autoscaling_algorithm=NONE
```

## Motivos

1. **Cumple R5.** En el minuto más cargado entraron 2.510 mensajes por segundo y la cola no creció.
2. **Tiene margen.** Al ponerse al día después del arranque procesó unos 4.300 por segundo durante un minuto.
3. **Evita los frenos por cambio de escala.** El 16/12, al pasar de 1 a 2 workers, la marca de agua se detuvo unos 4 minutos. Oro depende de ella para cerrar cada minuto, y R2 permite 2.
4. **La CPU no sirve para decidir la escala en este pipeline.** Se mantuvo cerca del 95 % con 750 mensajes por segundo y también con 2.100. El autoescalado sumó el segundo worker "debido al alto uso de CPU", aunque uno solo seguía el ritmo. Para saber si alcanza miramos la cola de Pub/Sub.
5. **Entra en el presupuesto.** Con los precios de nuestra factura, los dos workers cuestan USD 0,33 por hora.

## Alternativas consideradas

| Alternativa | Por qué no |
|---|---|
| 1 worker fijo | Cuesta la mitad, USD 0,17 por hora. De noche alcanza, pero llegó a unos 2.100 por segundo y sin la capa oro: no cubre R5 |
| Autoescalado de 1 a 2 | Ahorra de noche, pero cada cambio puede frenar los resultados |
| 1 worker `e2-standard-4` | Las mismas vCPU y memoria. Una falla de esa máquina frena todo el procesamiento. No lo probamos |
| 3 o más workers | Suma USD 0,17 por hora cada uno. Con la carga medida no hace falta |

## Consecuencias

- **De noche sobra capacidad.** Es el precio de no tener cambios de escala.
- **Si el tráfico supera lo medido, nadie agrega workers solo.** La alerta sobre la cola de Pub/Sub tiene que avisar, y hay que relanzar el job con más máquinas.
- **El arranque acumula cola.** Los workers tardan unos 2 minutos en estar listos. El 17/12 la cola llegó a 85.512 mensajes y se normalizó a los 7 minutos de encender.
- **Costo estimado de Dataflow:** unos USD 0,50 por hora con el tráfico de la tarde, sumando los datos que procesa Streaming Engine. Falta confirmarlo cuando la factura incluya el 17/12.
- **Los dos frenos del 16/12 no se repitieron**, pero es una sola corrida de 76 minutos. La de 24 horas lo tiene que confirmar.

## Detalle del costo

Precios tomados de la exportación de facturación del 16/12:

| Concepto | Precio unitario | Por hora, con 2 workers |
|---|---|---|
| vCPU | USD 0,069 por hora | 0,276 |
| Memoria | USD 0,00356 por GiB y hora | 0,057 |
| Datos procesados | USD 0,018 por GiB | Unos 0,16 con el tráfico de la tarde |

## Evidencia

- 16/12: `tfi/evidencias/etapa2_03_metricas_escalado_automatico.png` y `etapa2_06_uso_de_cpu.png`
- 17/12: `tfi/evidencias/etapa3_09_actualidad_de_los_datos.png`, `etapa3_11_capacidad_de_procesamiento.png` y `etapa3_12_uso_de_cpu.png`
- Configuración: `tfi/despliegue/encender.sh`

## Fuentes

- Autoescalado en streaming: <https://cloud.google.com/dataflow/docs/guides/tune-horizontal-autoscaling>
- Precios de Dataflow: <https://cloud.google.com/dataflow/pricing>
