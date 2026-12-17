#!/usr/bin/env bash
# Enciende el pipeline: crea las suscripciones y lanza el job de Dataflow.
# DESDE ACA SE GASTA CREDITO. Para apagarlo: apagar.sh
set -euo pipefail
: "${PROYECTO:?Falta PROYECTO}" "${REGION:?Falta REGION}" "${BUCKET:?Falta BUCKET}"
JOB="taxi-etl"
TOPICO="projects/pubsub-public-data/topics/taxirides-realtime"
cd "$(dirname "$0")/../beam"

python -c "import apache_beam" 2>/dev/null || {
  echo "Falta activar Beam. Ejecuta: source ~/venv-beam/bin/activate"; exit 1; }

ACTIVO=$(gcloud dataflow jobs list --region="$REGION" --status=active \
  --filter="name=$JOB" --format="value(id)")
if [ -n "$ACTIVO" ]; then
  echo "Ya hay un job encendido: $ACTIVO"; exit 1
fi

echo "1. Topico de pruebas"
gcloud pubsub topics describe taxi-pruebas >/dev/null 2>&1 ||
  gcloud pubsub topics create taxi-pruebas

echo "2. Suscripciones"
crear_sub() {
  gcloud pubsub subscriptions describe "$1" >/dev/null 2>&1 ||
    gcloud pubsub subscriptions create "$1" --topic="$2" \
      --ack-deadline=60 --message-retention-duration=1d
}
crear_sub sub-taxi "$TOPICO"
crear_sub sub-pruebas taxi-pruebas
# Bronce: Pub/Sub guarda el mensaje crudo en el bucket, sin pasar por Dataflow
gcloud pubsub subscriptions describe sub-bronce >/dev/null 2>&1 ||
  gcloud pubsub subscriptions create sub-bronce --topic="$TOPICO" \
    --cloud-storage-bucket="$BUCKET" \
    --cloud-storage-file-prefix="bronce/" \
    --cloud-storage-file-datetime-format="YYYY-MM-DD/hh_mm_ssZ" \
    --cloud-storage-file-suffix=".jsonl" \
    --cloud-storage-max-duration=2m

# Dos workers fijos: al sumar uno en marcha, la marca de agua se freno 4 minutos
echo "3. Job de Dataflow (tarda un par de minutos en enviarse)"
python pipeline.py \
  --runner=DataflowRunner \
  --project="$PROYECTO" \
  --region="$REGION" \
  --job_name="$JOB" \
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
  --tabla_viajes="$PROYECTO:taxi_oro.viajes"

echo
echo "Encendido a las $(date -u +%H:%M) UTC. Acordate de apagarlo con apagar.sh"
echo "https://console.cloud.google.com/dataflow/jobs?project=$PROYECTO"
