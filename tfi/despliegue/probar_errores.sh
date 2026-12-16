#!/usr/bin/env bash
# Publica en taxi-pruebas seis mensajes rotos y uno valido repetido.
# Esperado: seis filas en taxi_bronce.errores y una sola en taxi_plata.eventos_viaje.
set -euo pipefail
: "${PROYECTO:?Falta PROYECTO}"

ID="prueba-$(date -u +%H%M%S)"
AHORA=$(date -u +%Y-%m-%dT%H:%M:%S.000Z)

# El atributo ts es obligatorio: de ahi saca el pipeline la hora del evento
publicar() {
  gcloud pubsub topics publish taxi-pruebas --project="$PROYECTO" \
    --attribute="ts=$AHORA" --message="$1" >/dev/null
  echo "   enviado: $2"
}
# Uso: mensaje ride_id latitud taximetro estado
mensaje() {
  printf '{"ride_id":"%s","point_idx":0,"latitude":%s,"longitude":-73.98,"timestamp":"%s","meter_reading":%s,"meter_increment":0,"ride_status":"%s","passenger_count":1}' \
    "$1" "$2" "$AHORA" "$3" "$4"
}

echo "Mensajes rotos"
publicar '{"ride_id":"roto","point_idx":0,"latitu' "json_invalido"
publicar '{"ride_id":"roto","point_idx":0}' "campo_faltante"
publicar "$(mensaje roto '"cuarenta"' 0 pickup)" "tipo_invalido"
publicar "$(mensaje roto 40.75 0 volando)" "estado_desconocido"
publicar "$(mensaje roto -34.60 0 pickup)" "fuera_de_nueva_york"
publicar "$(mensaje roto 40.75 -5 pickup)" "valor_negativo"

echo "Mensaje valido, dos veces: $ID"
publicar "$(mensaje "$ID" 40.75 0 pickup)" "primera vez"
publicar "$(mensaje "$ID" 40.75 0 pickup)" "repetido"
