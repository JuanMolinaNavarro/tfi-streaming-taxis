#!/usr/bin/env bash
# Pruebas de falla controlada. Cada accion anota la hora UTC en ~/fallas_tfi.log,
# para medir despues cuanto tardo la deteccion y la recuperacion.
#   falla.sh cancelar           cancela el job sin drenar
#   falla.sh recuperar          vuelve a encender con el flujo 'encender'
#   falla.sh invalidos [N]      publica N mensajes rotos (20000 si no se indica)
#   falla.sh quitar-permiso     le saca a sa-dataflow el permiso de escribir en BigQuery
#   falla.sh devolver-permiso   se lo devuelve
#   falla.sh anotar "texto"     anota una hora a mano (por ejemplo, cuando llego el correo)
#   falla.sh ver                muestra lo anotado
set -euo pipefail
: "${PROYECTO:?Falta PROYECTO}" "${REGION:?Falta REGION}"
cd "$(dirname "$0")"
JOB="taxi-etl"
CUENTA="serviceAccount:sa-dataflow@$PROYECTO.iam.gserviceaccount.com"
ROL="roles/bigquery.dataEditor"
REGISTRO="$HOME/fallas_tfi.log"

anotar() {
  echo "$(date -u +%Y-%m-%dT%H:%M:%SZ)  $1" | tee -a "$REGISTRO"
}
activos() {
  gcloud dataflow jobs list --region="$REGION" --status=active \
    --filter="name=$JOB" --format="value(id)"
}

case "${1:-ver}" in
  cancelar)
    ID=$(activos)
    [ -n "$ID" ] || { echo "No hay un job encendido."; exit 1; }
    gcloud dataflow jobs cancel $ID --region="$REGION"
    anotar "cancelar: se pidio cancelar el job $ID" ;;
  recuperar)
    anotar "recuperar: se pidio volver a encender"
    # No se puede lanzar un job nuevo hasta que el anterior termine de cancelarse
    while [ -n "$(activos)" ]; do
      echo "   El job anterior todavia se esta cancelando..."; sleep 10
    done
    gcloud workflows run encender --location="$REGION" --format="value(state, result)"
    anotar "recuperar: el job nuevo esta en ejecucion" ;;
  invalidos)
    python -c "from google.cloud import pubsub_v1" 2>/dev/null || {
      echo "Falta activar Beam. Ejecuta: source ~/venv-beam/bin/activate"; exit 1; }
    anotar "invalidos: empieza la publicacion de ${2:-20000} mensajes rotos"
    python inyectar_invalidos.py "${2:-20000}"
    anotar "invalidos: termino la publicacion" ;;
  quitar-permiso)
    gcloud projects remove-iam-policy-binding "$PROYECTO" \
      --member="$CUENTA" --role="$ROL" --condition=None --quiet >/dev/null
    anotar "quitar-permiso: sa-dataflow ya no tiene $ROL" ;;
  devolver-permiso)
    gcloud projects add-iam-policy-binding "$PROYECTO" \
      --member="$CUENTA" --role="$ROL" --condition=None --quiet >/dev/null
    anotar "devolver-permiso: sa-dataflow vuelve a tener $ROL" ;;
  anotar)
    anotar "nota: ${2:?Falta el texto}" ;;
  ver) ;;
  *)
    echo "Uso: falla.sh cancelar | recuperar | invalidos [N] | quitar-permiso | devolver-permiso | anotar \"texto\" | ver"
    exit 1 ;;
esac
echo
echo "Anotado hasta ahora ($REGISTRO):"
cat "$REGISTRO" 2>/dev/null || echo "   nada todavia"
