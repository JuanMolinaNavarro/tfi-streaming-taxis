#!/usr/bin/env bash
# Elimina todo lo que crea este repositorio. NO SE PUEDE DESHACER.
#   bash destruir.sh              elimina los recursos, uno por uno, y deja el proyecto
#   bash destruir.sh --proyecto   ademas elimina el proyecto entero
# Antes de borrar pide escribir el ID del proyecto. Se puede ejecutar varias veces.
set -uo pipefail
: "${PROYECTO:?Falta PROYECTO}" "${REGION:?Falta REGION}" "${BUCKET:?Falta BUCKET}"
cd "$(dirname "$0")"
JOB="taxi-etl"

echo "Se va a eliminar TODO el TFI del proyecto $PROYECTO:"
echo "job de Dataflow, suscripciones, topico, flujos, programacion, alertas, SLO,"
echo "tablero, bucket gs://$BUCKET, los datasets de BigQuery y las cuentas de servicio."
[ "${1:-}" = "--proyecto" ] && echo "Al final se elimina tambien el proyecto."
read -r -p "Para confirmar, escribi el ID del proyecto: " RESPUESTA
[ "$RESPUESTA" = "$PROYECTO" ] || { echo "No coincide. No se borro nada."; exit 1; }

quitar() {  # descripcion, comando...: un recurso que ya no existe no es un error
  local QUE="$1"; shift
  if SALIDA=$("$@" 2>&1); then
    echo "   borrado: $QUE"
  elif echo "$SALIDA" | grep -qiE "not ?found|does not exist|NOT_FOUND|404|no existe"; then
    echo "   no existia: $QUE"
  else
    echo "   FALLO $QUE: $(echo "$SALIDA" | tail -1)"; FALLAS=$((FALLAS + 1))
  fi
}
FALLAS=0

echo "1. Programacion"
for T in encender apagar lotes; do
  quitar "trabajo $T" gcloud scheduler jobs delete "$T" --location="$REGION" --quiet
done

echo "2. Job de Dataflow (se cancela: ya no hace falta drenarlo)"
for ID in $(gcloud dataflow jobs list --region="$REGION" --status=active \
            --filter="name=$JOB" --format="value(id)"); do
  quitar "job $ID" gcloud dataflow jobs cancel "$ID" --region="$REGION"
done

echo "3. Flujos de Workflows"
for W in encender apagar lotes; do
  quitar "flujo $W" gcloud workflows delete "$W" --location="$REGION" --quiet
done

echo "4. Pub/Sub"
for S in sub-taxi sub-pruebas sub-bronce; do
  quitar "suscripcion $S" gcloud pubsub subscriptions delete "$S" --quiet
done
quitar "topico taxi-pruebas" gcloud pubsub topics delete taxi-pruebas --quiet

echo "5. Observabilidad: alertas, SLO, tablero y canal"
python3 observar.py --borrar || FALLAS=$((FALLAS + 1))

echo "6. Bucket"
quitar "gs://$BUCKET" gcloud storage rm --recursive "gs://$BUCKET" --quiet

echo "7. Datasets de BigQuery"
for D in taxi_bronce taxi_plata taxi_oro taxi_calidad facturacion; do
  quitar "dataset $D" bq rm -r -f -d "$PROYECTO:$D"
done

echo "8. Cuentas de servicio y sus roles"
for SA in sa-dataflow sa-orquestador; do
  MIEMBRO="serviceAccount:$SA@$PROYECTO.iam.gserviceaccount.com"
  for ROL in $(gcloud projects get-iam-policy "$PROYECTO" --flatten="bindings[].members" \
               --filter="bindings.members:$MIEMBRO" --format="value(bindings.role)"); do
    gcloud projects remove-iam-policy-binding "$PROYECTO" --member="$MIEMBRO" \
      --role="$ROL" --condition=None --quiet >/dev/null 2>&1 || true
  done
  quitar "cuenta $SA" gcloud iam service-accounts delete \
    "$SA@$PROYECTO.iam.gserviceaccount.com" --quiet
done

echo
echo "9. Control: todas las listas tienen que salir vacias"
echo "--- jobs activos";    gcloud dataflow jobs list --region="$REGION" --status=active
echo "--- suscripciones";   gcloud pubsub subscriptions list --format="value(name)"
echo "--- topicos";         gcloud pubsub topics list --format="value(name)"
echo "--- flujos";          gcloud workflows list --location="$REGION" --format="value(name)"
echo "--- programacion";    gcloud scheduler jobs list --location="$REGION" --format="value(name)"
echo "--- buckets";         gcloud storage ls
echo "--- datasets";        bq ls
echo "--- cuentas propias"; gcloud iam service-accounts list --filter="email~^sa-" --format="value(email)"

if [ "$FALLAS" -gt 0 ]; then
  echo; echo "Hubo $FALLAS fallas. Revisalas y volve a ejecutar el script."; exit 1
fi

if [ "${1:-}" = "--proyecto" ]; then
  echo; echo "10. Proyecto"
  gcloud projects delete "$PROYECTO" --quiet
  echo "Proyecto marcado para eliminar. Google lo borra del todo a los 30 dias."
else
  echo
  echo "Recursos eliminados. Quedan fuera de este script, porque son de la cuenta de"
  echo "facturacion: los presupuestos y la exportacion de facturacion a BigQuery."
fi
