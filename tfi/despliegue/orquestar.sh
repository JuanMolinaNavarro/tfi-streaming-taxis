#!/usr/bin/env bash
# Deja lista la orquestacion: tablas, procedimientos, plantilla de Dataflow y flujos.
# No enciende nada. Hay que repetirlo si cambia el SQL, pipeline.py o un flujo.
set -euo pipefail
: "${PROYECTO:?Falta PROYECTO}" "${REGION:?Falta REGION}" "${BUCKET:?Falta BUCKET}"
cd "$(dirname "$0")"

python -c "import apache_beam" 2>/dev/null || {
  echo "Falta activar Beam. Ejecuta: source ~/venv-beam/bin/activate"; exit 1; }

echo "1. Tablas y procedimientos de BigQuery"
for F in ../sql/0*.sql; do
  SALIDA=$(bq query --use_legacy_sql=false --quiet < "$F" 2>&1) || {
    echo "Fallo $F:"; echo "$SALIDA"; exit 1; }
  echo "   $(basename "$F")"
done

echo "2. Topico de pruebas"
gcloud pubsub topics describe taxi-pruebas >/dev/null 2>&1 ||
  gcloud pubsub topics create taxi-pruebas

echo "3. Plantilla de Dataflow (tarda un par de minutos)"
bash enviar.sh --template_location="gs://$BUCKET/plantillas/taxi-etl"
gcloud storage ls "gs://$BUCKET/plantillas/taxi-etl"

echo "4. Flujos de Workflows"
for W in encender apagar lotes; do
  gcloud workflows deploy "$W" --location="$REGION" \
    --source="../orquestacion/$W.yaml" \
    --service-account="sa-orquestador@$PROYECTO.iam.gserviceaccount.com" \
    --format="value(name, state)"
done

echo "Listo. No se encendio nada."
