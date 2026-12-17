#!/usr/bin/env bash
# Envia pipeline.py a Dataflow con la configuracion del TFI.
# Lo usan encender.sh (lanza el job) y orquestar.sh (solo guarda la plantilla).
set -euo pipefail
: "${PROYECTO:?Falta PROYECTO}" "${REGION:?Falta REGION}" "${BUCKET:?Falta BUCKET}"
cd "$(dirname "$0")/../beam"

# Dos workers fijos: al sumar uno en marcha, la marca de agua se freno 4 minutos
python pipeline.py \
  --runner=DataflowRunner \
  --project="$PROYECTO" \
  --region="$REGION" \
  --job_name=taxi-etl \
  --temp_location="gs://$BUCKET/tmp" \
  --staging_location="gs://$BUCKET/staging" \
  --service_account_email="sa-dataflow@$PROYECTO.iam.gserviceaccount.com" \
  --machine_type=e2-standard-2 \
  --num_workers=2 \
  --max_num_workers=2 \
  --autoscaling_algorithm=NONE \
  --suscripcion="projects/$PROYECTO/subscriptions/sub-taxi" \
  --suscripcion_pruebas="projects/$PROYECTO/subscriptions/sub-pruebas" \
  --tabla_plata="$PROYECTO:taxi_plata.eventos_viaje" \
  --tabla_errores="$PROYECTO:taxi_bronce.errores" \
  --tabla_minuto="$PROYECTO:taxi_oro.metricas_minuto" \
  --tabla_viajes="$PROYECTO:taxi_oro.viajes" \
  "$@"
