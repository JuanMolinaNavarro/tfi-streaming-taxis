#!/usr/bin/env bash
# Crea la infraestructura base del TFI. Requiere PROYECTO, REGION y BUCKET.
set -euo pipefail
: "${PROYECTO:?Falta PROYECTO}" "${REGION:?Falta REGION}" "${BUCKET:?Falta BUCKET}"

echo "1. Bucket, con borrado automatico de bronce a los 7 dias"
gcloud storage buckets describe "gs://$BUCKET" >/dev/null 2>&1 ||
  gcloud storage buckets create "gs://$BUCKET" --location="$REGION" --uniform-bucket-level-access
REGLA=$(mktemp)
echo '{"rule":[{"action":{"type":"Delete"},"condition":{"age":7,"matchesPrefix":["bronce/"]}}]}' > "$REGLA"
gcloud storage buckets update "gs://$BUCKET" --lifecycle-file="$REGLA"

echo "2. Datasets, en US para poder cruzar con el dataset publico de zonas"
for D in taxi_bronce taxi_plata taxi_oro taxi_calidad; do
  bq show "$PROYECTO:$D" >/dev/null 2>&1 || bq --location=US mk -d "$PROYECTO:$D"
done

echo "3. Cuentas de servicio"
for SA in sa-dataflow sa-orquestador; do
  CORREO="$SA@$PROYECTO.iam.gserviceaccount.com"
  if ! gcloud iam service-accounts describe "$CORREO" >/dev/null 2>&1; then
    gcloud iam service-accounts create "$SA"
    sleep 15
  fi
done

echo "4. Roles"
dar_rol() {
  gcloud projects add-iam-policy-binding "$PROYECTO" \
    --member="serviceAccount:$1@$PROYECTO.iam.gserviceaccount.com" \
    --role="roles/$2" --condition=None --quiet >/dev/null
  echo "   $1: $2"
}
# pubsub.editor: Dataflow crea su propia suscripcion para seguir la hora de los eventos
for R in dataflow.worker pubsub.editor bigquery.dataEditor \
         bigquery.jobUser storage.objectAdmin artifactregistry.reader; do
  dar_rol sa-dataflow "$R"
done
# compute.viewer: para lanzar un job hay que poder leer los tipos de maquina
for R in dataflow.developer compute.viewer pubsub.editor bigquery.dataEditor \
         bigquery.jobUser storage.objectAdmin workflows.invoker logging.logWriter; do
  dar_rol sa-orquestador "$R"
done
# La orquestacion lanza jobs que corren con la identidad del pipeline
gcloud iam service-accounts add-iam-policy-binding \
  "sa-dataflow@$PROYECTO.iam.gserviceaccount.com" \
  --member="serviceAccount:sa-orquestador@$PROYECTO.iam.gserviceaccount.com" \
  --role="roles/iam.serviceAccountUser" --quiet >/dev/null

echo "5. Bronce: permiso para que Pub/Sub escriba en el bucket, y tabla para leerlo"
NUMERO=$(gcloud projects describe "$PROYECTO" --format="value(projectNumber)")
for R in objectCreator legacyBucketReader; do
  gcloud storage buckets add-iam-policy-binding "gs://$BUCKET" \
    --member="serviceAccount:service-$NUMERO@gcp-sa-pubsub.iam.gserviceaccount.com" \
    --role="roles/storage.$R" >/dev/null
  echo "   Pub/Sub: $R"
done
# Cada linea es un mensaje. El delimitador es un caracter que nunca aparece en el JSON
bq query --use_legacy_sql=false --quiet "
CREATE OR REPLACE EXTERNAL TABLE taxi_bronce.crudo (linea STRING)
OPTIONS (format = 'CSV', field_delimiter = '\\x01', quote = '',
         uris = ['gs://$BUCKET/bronce/*'])"

echo "Listo."
