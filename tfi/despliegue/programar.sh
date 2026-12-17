#!/usr/bin/env bash
# Programa la orquestacion con Cloud Scheduler, en hora de Argentina.
#   programar.sh 09:00 13:00   enciende y apaga todos los dias a esas horas, y corre
#                              los lotes cada hora. EL ENCENDIDO GASTA CREDITO.
#   programar.sh lotes         solo los lotes, cada hora. Pausa el encendido
#   programar.sh pausar        pausa todo (no apaga un job que ya este encendido)
#   programar.sh ver           muestra lo programado
set -euo pipefail
: "${PROYECTO:?Falta PROYECTO}" "${REGION:?Falta REGION}"
ZONA="America/Argentina/Buenos_Aires"

programar() {  # flujo, horario en formato cron
  local ACCION=create
  gcloud scheduler jobs describe "$1" --location="$REGION" >/dev/null 2>&1 && ACCION=update
  gcloud scheduler jobs "$ACCION" http "$1" --location="$REGION" \
    --schedule="$2" --time-zone="$ZONA" --http-method=POST \
    --uri="https://workflowexecutions.googleapis.com/v1/projects/$PROYECTO/locations/$REGION/workflows/$1/executions" \
    --message-body="{}" \
    --oauth-service-account-email="sa-orquestador@$PROYECTO.iam.gserviceaccount.com" \
    --quiet >/dev/null
  # Al actualizar, un trabajo pausado sigue pausado
  gcloud scheduler jobs resume "$1" --location="$REGION" --quiet >/dev/null 2>&1 || true
}

pausar() {  # si no existe o ya esta pausado, no hace nada
  gcloud scheduler jobs pause "$1" --location="$REGION" --quiet >/dev/null 2>&1 || true
}

ver() {
  gcloud scheduler jobs list --location="$REGION" \
    --format="table(name.basename(), schedule, timeZone, state)"
}

HORA='^([01][0-9]|2[0-3]):[0-5][0-9]$'
case "${1:-ver}" in
  ver) ;;
  pausar)
    pausar encender; pausar apagar; pausar lotes ;;
  lotes)
    pausar encender
    programar lotes "10 * * * *" ;;
  *)
    if ! [[ "$1" =~ $HORA && "${2:-}" =~ $HORA && "$1" != "$2" ]]; then
      echo "Uso: programar.sh HH:MM HH:MM | lotes | pausar | ver"; exit 1
    fi
    # Primero el apagado: si algo falla, que no quede solo el encendido
    programar apagar "$((10#${2#*:})) $((10#${2%:*})) * * *"
    programar lotes "10 * * * *"
    programar encender "$((10#${1#*:})) $((10#${1%:*})) * * *" ;;
esac
ver
