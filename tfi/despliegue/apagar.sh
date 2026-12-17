#!/usr/bin/env bash
# Apaga el pipeline: drena el job (termina lo que tiene en curso) y borra
# las suscripciones. Se puede ejecutar varias veces.
set -euo pipefail
: "${PROYECTO:?Falta PROYECTO}" "${REGION:?Falta REGION}"
JOB="taxi-etl"
ESPERA_MAX=1200  # segundos

activos() {
  gcloud dataflow jobs list --region="$REGION" --status=active \
    --filter="name=$JOB" --format="value(id)"
}

echo "1. Drenar el job"
IDS=$(activos)
for ID in $IDS; do
  echo "   $ID"
  gcloud dataflow jobs drain "$ID" --region="$REGION" ||
    echo "   No acepto el drenado; puede que ya se este drenando"
done

INICIO=$SECONDS
while true; do
  IDS=$(activos)
  [ -z "$IDS" ] && break
  if (( SECONDS - INICIO > ESPERA_MAX )); then
    echo "El job sigue activo despues de 20 minutos. Cancelalo a mano:"
    echo "gcloud dataflow jobs cancel $IDS --region=$REGION"
    echo "Despues volve a ejecutar este script para borrar las suscripciones."
    exit 1
  fi
  echo "   Drenando... ($((SECONDS - INICIO)) s)"
  sleep 20
done

echo "2. Borrar las suscripciones"
for S in sub-taxi sub-pruebas sub-bronce; do
  if gcloud pubsub subscriptions describe "$S" >/dev/null 2>&1; then
    gcloud pubsub subscriptions delete "$S" --quiet
  fi
done

echo "3. Control: las dos listas tienen que estar vacias"
gcloud dataflow jobs list --region="$REGION" --status=active
gcloud pubsub subscriptions list --format="value(name)"
echo "Apagado."
