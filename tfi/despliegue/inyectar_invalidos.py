"""Publica mensajes rotos en el topico taxi-pruebas, para probar la alerta de tasa
de errores. El pipeline tiene que rechazarlos todos y guardarlos en taxi_bronce.errores.

  python inyectar_invalidos.py 20000
"""
import json
import os
import sys
from datetime import datetime, timezone

from google.cloud import pubsub_v1

cantidad = int(sys.argv[1]) if len(sys.argv) > 1 else 20000
ahora = datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%S.000Z')
tanda = 'falla-' + datetime.now(timezone.utc).strftime('%H%M%S')


def mensaje(**cambios):
    base = {
        'ride_id': tanda, 'point_idx': 0, 'latitude': 40.75, 'longitude': -73.98,
        'timestamp': ahora, 'meter_reading': 0, 'meter_increment': 0,
        'ride_status': 'pickup', 'passenger_count': 1}
    return json.dumps(dict(base, **cambios)).encode('utf-8')


# Un mensaje por cada motivo de rechazo del pipeline
ROTOS = [
    b'{"ride_id":"' + tanda.encode() + b'","point_idx":0,"latitu',     # json_invalido
    json.dumps({'ride_id': tanda, 'point_idx': 0}).encode('utf-8'),    # campo_faltante
    mensaje(latitude='cuarenta'),                                      # tipo_invalido
    mensaje(ride_status='volando'),                                    # estado_desconocido
    mensaje(latitude=-34.60, longitude=-58.38),                        # fuera_de_nueva_york
    mensaje(meter_reading=-5),                                         # valor_negativo
]

publicador = pubsub_v1.PublisherClient()
topico = publicador.topic_path(os.environ['PROYECTO'], 'taxi-pruebas')
# El atributo ts es obligatorio: de ahi saca el pipeline la hora del evento
envios = [publicador.publish(topico, ROTOS[i % len(ROTOS)], ts=ahora) for i in range(cantidad)]
for envio in envios:
    envio.result(timeout=120)
print('Publicados %d mensajes rotos. Tanda: %s' % (cantidad, tanda))
