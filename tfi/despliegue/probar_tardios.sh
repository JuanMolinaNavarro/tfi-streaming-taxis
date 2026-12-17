#!/usr/bin/env bash
# Prueba que pasa con los datos que llegan tarde. Necesita el pipeline encendido.
#   1. Un evento del minuto anterior, dentro del minuto de margen: corrige oro.
#   2. Un evento de hace cinco minutos, fuera del margen: llega a plata, no a oro.
#   3. El primero otra vez: es un repetido y se descarta.
# El resultado se ve con sql/control/08_tardios.sql
set -euo pipefail
: "${PROYECTO:?Falta PROYECTO}"

# Uso: publicar ride_id segundos_desde_1970
publicar() {
  local HORA
  HORA=$(date -u -d "@$2" +%Y-%m-%dT%H:%M:%S.000Z)
  gcloud pubsub topics publish taxi-pruebas --project="$PROYECTO" --attribute="ts=$HORA" \
    --message="{\"ride_id\":\"$1\",\"point_idx\":0,\"latitude\":40.75,\"longitude\":-73.98,\"timestamp\":\"$HORA\",\"meter_reading\":0,\"meter_increment\":0,\"ride_status\":\"pickup\",\"passenger_count\":1}" >/dev/null
  echo "   $(date -u +%H:%M:%S)  enviado $1, con hora de evento $HORA"
}

# La marca de agua va unos 35 s atrasada. En el segundo 50 el minuto anterior
# ya cerro y todavia esta dentro del margen.
FALTA=$(( (50 - $(date +%s) % 60 + 60) % 60 ))
echo "Espero $FALTA segundos para caer en el momento justo"
sleep "$FALTA"

T=$(date +%s)
MINUTO=$(( T - T % 60 ))
ID=$(date -u +%H%M%S)
publicar "prueba-dentro-$ID" $(( MINUTO - 30 ))
publicar "prueba-fuera-$ID" $(( MINUTO - 270 ))
publicar "prueba-dentro-$ID" $(( MINUTO - 30 ))
echo "Espera 2 minutos y ejecuta la consulta 08_tardios.sql"
