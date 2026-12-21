# Pipeline ETL en streaming con observabilidad en Google Cloud

Trabajo Final Integrador de Computación en la Nube · UTN FRT · 2026

Lee en tiempo real los viajes de taxi de Nueva York desde un tópico público de Pub/Sub,
los valida y agrega con Dataflow, los guarda en BigQuery por capas (bronce, plata y oro)
y los muestra en un tablero. Incluye orquestación, controles de calidad, alertas, SLO,
pruebas de falla y el costo por hora.

![Arquitectura](tfi/diagramas/arquitectura.png)

## Qué hay en el repositorio

| Carpeta | Contenido |
|---|---|
| `tfi/beam/` | El pipeline de Apache Beam (`pipeline.py`), sus pruebas y un archivo para probar en local |
| `tfi/sql/` | Tablas, procedimientos de lotes, controles de calidad, reproceso y vistas. En `control/` están las consultas de verificación |
| `tfi/orquestacion/` | Los tres flujos de Workflows: `encender`, `apagar` y `lotes` |
| `tfi/despliegue/` | Scripts de `gcloud` para crear, encender, probar, apagar y eliminar todo |
| `tfi/observabilidad/` | Tablero, alertas y SLO de Cloud Monitoring, exportados en JSON |
| `tfi/diagramas/` | Diagrama de arquitectura: fuente (`.svg`) y exportación (`.png`) |
| `tfi/adr/` | Decisiones de arquitectura |
| `tfi/docs/` | Requerimientos, observabilidad y linaje |
| `tfi/postmortems/` | Un postmortem por cada prueba de falla |
| `tfi/evidencias/` | Capturas de cada corrida |

## Reproducir el pipeline desde cero

Todo se ejecuta en **Cloud Shell**. Hace falta un proyecto de Google Cloud con
facturación activa. Encendido, el pipeline cuesta entre USD 0,75 y 0,95 por hora.

### 1. Variables y servicios

```bash
export PROYECTO="el-id-de-tu-proyecto"
export REGION="us-central1"
export BUCKET="$PROYECTO-taxi"
gcloud config set project "$PROYECTO"

gcloud services enable \
  compute.googleapis.com iam.googleapis.com pubsub.googleapis.com \
  dataflow.googleapis.com bigquery.googleapis.com storage.googleapis.com \
  logging.googleapis.com monitoring.googleapis.com workflows.googleapis.com \
  cloudscheduler.googleapis.com cloudbuild.googleapis.com \
  artifactregistry.googleapis.com datalineage.googleapis.com dataplex.googleapis.com
```

Las tres variables tienen que estar definidas en cada sesión nueva de Cloud Shell.

### 2. Exportación de la facturación (opcional)

Solo hace falta para ver el costo por hora. Los datos tardan varias horas en aparecer.

```bash
bq --location=US mk -d "$PROYECTO:facturacion"
```

Después, en <https://console.cloud.google.com/billing/export>, activar la exportación
de **costo de uso estándar** al dataset `facturacion`.

### 3. Código y entorno de Beam

```bash
git clone https://github.com/JuanMolinaNavarro/tfi-streaming-taxis.git
cd tfi-streaming-taxis
python3 -m venv ~/venv-beam
source ~/venv-beam/bin/activate
pip install --quiet 'apache-beam[gcp]'
```

Prueba sin gastar nada:

```bash
cd tfi/beam
python -m unittest -v
python pipeline.py --archivo datos/prueba_local.jsonl
cd ../..
```

### 4. Infraestructura, orquestación y observabilidad

```bash
bash tfi/despliegue/desplegar.sh    # bucket, datasets, cuentas de servicio y roles
bash tfi/despliegue/orquestar.sh    # tablas, procedimientos, plantilla de Dataflow y flujos
export CORREO="tu_correo"           # a donde llegan las alertas
bash tfi/despliegue/observar.sh     # canal, alertas, SLO y tablero de Monitoring
```

Ninguno de los tres enciende el pipeline. Los tres se pueden repetir.

### 5. Encender

```bash
gcloud workflows run encender --location=$REGION
bash tfi/despliegue/programar.sh lotes   # lotes y controles de calidad, cada hora
```

El job `taxi-etl` tarda unos 3 minutos en empezar a escribir. Para encender y apagar
solo todos los días: `bash tfi/despliegue/programar.sh 09:00 13:00` (hora de Argentina).

### 6. Comprobar

```bash
bq query --use_legacy_sql=false < tfi/sql/control/05_oro_minuto.sql
bq query --use_legacy_sql=false < tfi/sql/control/07_latencia_oro.sql
bq query --use_legacy_sql=false < tfi/sql/control/09_bronce_contra_oro.sql
bq query --use_legacy_sql=false < tfi/sql/control/10_slo_24h.sql
bq query --use_legacy_sql=false < tfi/sql/control/12_costo_por_hora.sql
```

En `09_bronce_contra_oro.sql` las tres columnas `dif` tienen que dar 0: el pipeline
no perdió ni repitió mensajes.

### 7. Tablero de negocio

Looker Studio no se exporta a código, así que se arma a mano con tres fuentes de
BigQuery: `taxi_oro.v_tablero_ahora`, `v_tablero_minutos` y `v_tablero_zonas`
(definidas en `tfi/sql/06_tablero.sql`). Frescura de 1 minuto y credenciales del
propietario. El resultado está en `tfi/evidencias/tablero_looker_studio.pdf`.

### 8. Pruebas de falla

```bash
cd tfi/despliegue
bash falla.sh cancelar          # cancela el job sin drenar
bash falla.sh recuperar         # lo vuelve a encender
bash falla.sh invalidos         # publica 20.000 mensajes rotos
bash falla.sh quitar-permiso    # le saca a Dataflow el permiso de escribir en BigQuery
bash falla.sh devolver-permiso
bash falla.sh ver               # horas anotadas de cada accion
```

Para rehacer plata y oro desde bronce después de una falla (el período tiene que
haber terminado hace 3 horas o más):

```bash
gcloud workflows run lotes --location=$REGION \
  --data='{"desde": "2026-12-20T00:38:00Z", "hasta": "2026-12-20T00:54:00Z", "reprocesar": true}'
```

### 9. Apagar

```bash
gcloud workflows run apagar --location=$REGION
bash tfi/despliegue/programar.sh pausar
```

Apagado no gasta en Dataflow ni en Pub/Sub. Quedan el bucket y las tablas.

### 10. Eliminar todo

```bash
bash tfi/despliegue/destruir.sh              # elimina los recursos y deja el proyecto
bash tfi/despliegue/destruir.sh --proyecto   # ademas elimina el proyecto
```

Pide escribir el ID del proyecto antes de borrar. No se puede deshacer.

Los recursos se eliminaron el 21/12/2026, después de la defensa. La salida del script, con
las listas de control vacías, está en `tfi/evidencias/etapa6_20_recursos_eliminados.png`.

## Cómo funciona

- **Bronce.** Una suscripción de Pub/Sub escribe cada mensaje crudo en Cloud Storage,
  sin pasar por Dataflow. Se borra a los 7 días. Es la base del reproceso.
- **Plata.** Dataflow valida cada mensaje, descarta duplicados y guarda el inicio y el
  fin de cada viaje. Los mensajes inválidos van a `taxi_bronce.errores` con su motivo.
- **Oro en streaming.** Ventanas de 1 minuto por hora del evento, con resultado
  adelantado, resultado a tiempo y corrección por datos tardíos. Más un resumen por viaje.
- **Oro por lotes.** Cada hora, Workflows calcula las métricas por hora, los viajes
  por zona y ocho controles de calidad.

Las decisiones y sus motivos están en [`tfi/adr/`](tfi/adr/). Los requerimientos y
la caracterización de la fuente, en [`tfi/docs/requerimientos.md`](tfi/docs/requerimientos.md).

## Observabilidad

- Tablero de Cloud Monitoring con Pub/Sub, Dataflow, BigQuery y registros.
- Seis alertas con aviso por correo y dos SLO con presupuesto de error.
- Registros estructurados del pipeline y de la orquestación.
- Linaje: Dataplex para BigQuery y una tabla manual para el resto.

Detalle en [`tfi/docs/observabilidad.md`](tfi/docs/observabilidad.md) y
[`tfi/docs/linaje.md`](tfi/docs/linaje.md).

## Resultados de la corrida de 24 horas

Del 19/12/2026 a las 22:00 al 20/12/2026 a las 22:00, sin reinicios.

| Dato | Valor |
|---|---|
| Mensajes procesados | 170 millones |
| Tráfico | Entre 290 y 3.160 mensajes por segundo |
| Minutos con el resultado a tiempo | 1.440 de 1.440 (objetivo: 99 %) |
| Retraso del resultado definitivo | p95 37,9 s · máximo 118,6 s (límite: 120 s) |
| Costo por hora | Entre USD 0,75 y 1,04 (límite: 1,50) |
| Costo por millón de mensajes | Cerca de USD 0,10 |

El detalle por requerimiento está en [`tfi/docs/requerimientos.md`](tfi/docs/requerimientos.md).

## Pruebas de falla

Hechas el 19/12/2026 sobre el pipeline en marcha.

| Falla | Detección | Recuperación | Postmortem |
|---|---|---|---|
| Job de Dataflow cancelado | 48 s | 17 min 10 s | [1](tfi/postmortems/1_job_cancelado.md) |
| 20.000 mensajes inválidos | 10 min 42 s | Sin intervención | [2](tfi/postmortems/2_mensajes_invalidos.md) |
| Permiso de BigQuery quitado | 1 min 14 s | 13 min 57 s | [3](tfi/postmortems/3_permiso_quitado.md) |
