#!/usr/bin/env bash
# Crea o actualiza la observabilidad en Cloud Monitoring: canal de correo, alertas,
# SLO y tablero (carpeta ../observabilidad). No enciende nada y no gasta credito.
#   export CORREO=tu_correo     solo la primera vez, para crear el canal
#   bash observar.sh            crea o actualiza
#   bash observar.sh --simular  muestra lo que haria, sin cambiar nada
set -euo pipefail
: "${PROYECTO:?Falta PROYECTO}"
cd "$(dirname "$0")"
python3 observar.py "$@"
