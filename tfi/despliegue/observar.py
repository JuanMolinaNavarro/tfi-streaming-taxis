"""Crea o actualiza en Cloud Monitoring lo que esta en ../observabilidad:
el canal de correo, las alertas, los SLO y el tablero. Se puede ejecutar varias veces.

  python3 observar.py            crea o actualiza
  python3 observar.py --simular  no cambia nada: muestra lo que haria y valida el tablero
  python3 observar.py --borrar   elimina todo lo anterior (lo usa destruir.sh)
  python3 observar.py --borrar --simular   muestra lo que eliminaria
"""
import glob
import json
import os
import subprocess
import sys
import urllib.error
import urllib.parse
import urllib.request

PROYECTO = os.environ['PROYECTO']
SIMULAR = '--simular' in sys.argv
CARPETA = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'observabilidad')
V3 = 'https://monitoring.googleapis.com/v3/'
V1 = 'https://monitoring.googleapis.com/v1/'
BASE = 'projects/' + PROYECTO
CANAL = 'Correo TFI'
SERVICIO = 'taxi-etl'
TOKEN = os.environ.get('TOKEN') or subprocess.check_output(
    ['gcloud', 'auth', 'print-access-token'], text=True).strip()


class Rechazo(Exception):
    def __init__(self, codigo, mensaje):
        super().__init__(mensaje)
        self.codigo = codigo


def llamar(metodo, url, cuerpo=None, **consulta):
    if consulta:
        url += '?' + urllib.parse.urlencode(consulta)
    pedido = urllib.request.Request(
        url, method=metodo,
        data=None if cuerpo is None else json.dumps(cuerpo).encode('utf-8'),
        headers={'Authorization': 'Bearer ' + TOKEN, 'Content-Type': 'application/json',
                 'X-Goog-User-Project': PROYECTO})
    try:
        with urllib.request.urlopen(pedido) as respuesta:
            return json.loads(respuesta.read() or b'{}')
    except urllib.error.HTTPError as e:
        texto = e.read().decode('utf-8', 'replace')
        try:
            texto = json.loads(texto)['error']['message']
        except (ValueError, KeyError):
            pass
        raise Rechazo(e.code, texto) from None


def leer(ruta):
    with open(os.path.join(CARPETA, ruta), encoding='utf-8') as f:
        return json.load(f)


def guardar(que, nombre, existente, crear, actualizar):
    """Crea el recurso o lo actualiza si ya hay uno con el mismo nombre."""
    accion = 'actualizar' if existente else 'crear'
    if SIMULAR:
        print('   %-10s %s: %s' % (accion, que, nombre))
        return existente
    try:
        resultado = actualizar() if existente else crear()
    except Rechazo as e:
        print('   FALLO al %s %s "%s" (%s): %s' % (accion, que, nombre, e.codigo, e))
        FALLAS.append(nombre)
        return existente
    print('   listo      %s: %s' % (que, nombre))
    return resultado


FALLAS = []


def borrar(que, nombre, url, **consulta):
    if SIMULAR:
        print('   borraria   %s: %s' % (que, nombre))
        return
    try:
        llamar('DELETE', url, **consulta)
        print('   borrado    %s: %s' % (que, nombre))
    except Rechazo as e:
        if e.codigo == 404:
            return
        print('   FALLO al borrar %s "%s" (%s): %s' % (que, nombre, e.codigo, e))
        FALLAS.append(nombre)


def borrar_todo():
    """Elimina solo lo que crea este script: lo reconoce por el nombre."""
    nombres = {json.load(open(r, encoding='utf-8'))['displayName']
               for r in glob.glob(os.path.join(CARPETA, 'alertas', '*.json'))}
    for p in llamar('GET', V3 + BASE + '/alertPolicies').get('alertPolicies', []):
        if p.get('displayName') in nombres:
            borrar('alerta', p['displayName'], V3 + p['name'])
    ruta = BASE + '/services/' + SERVICIO
    try:
        slos = llamar('GET', V3 + ruta + '/serviceLevelObjectives').get(
            'serviceLevelObjectives', [])
        for s in slos:
            borrar('SLO', s.get('displayName', s['name']), V3 + s['name'])
        borrar('servicio', SERVICIO, V3 + ruta)
    except Rechazo as e:
        if e.codigo != 404:
            raise
    nombre = leer('tablero.json')['displayName']
    for t in llamar('GET', V1 + BASE + '/dashboards').get('dashboards', []):
        if t.get('displayName') == nombre:
            borrar('tablero', nombre, V1 + t['name'])
    for c in llamar('GET', V3 + BASE + '/notificationChannels').get('notificationChannels', []):
        if c.get('displayName') == CANAL:
            borrar('canal', CANAL, V3 + c['name'], force='true')
    if FALLAS:
        sys.exit('Hubo fallas: ' + ', '.join(FALLAS))
    print('Simulacion: no se borro nada.' if SIMULAR else 'Observabilidad eliminada.')


if '--borrar' in sys.argv:
    borrar_todo()
    sys.exit(0)

print('1. Canal de notificacion')
canales = llamar('GET', V3 + BASE + '/notificationChannels').get('notificationChannels', [])
canal = next((c for c in canales if c.get('displayName') == CANAL), None)
if canal:
    print('   ya existe  canal: ' + CANAL)
elif SIMULAR:
    print('   crear      canal: ' + CANAL)
else:
    correo = os.environ.get('CORREO', '')
    if '@' not in correo:
        sys.exit('Falta el correo. Ejecuta antes: export CORREO=tu_correo')
    canal = llamar('POST', V3 + BASE + '/notificationChannels', {
        'type': 'email', 'displayName': CANAL, 'labels': {'email_address': correo}})
    print('   listo      canal: ' + CANAL)

print('2. Alertas')
politicas = llamar('GET', V3 + BASE + '/alertPolicies').get('alertPolicies', [])
for ruta in sorted(glob.glob(os.path.join(CARPETA, 'alertas', '*.json'))):
    alerta = leer(ruta)
    alerta['notificationChannels'] = [canal['name']] if canal else []
    vieja = next((p for p in politicas if p.get('displayName') == alerta['displayName']), None)
    guardar('alerta', alerta['displayName'], vieja,
            lambda: llamar('POST', V3 + BASE + '/alertPolicies', alerta),
            lambda: llamar('PATCH', V3 + vieja['name'], dict(alerta, name=vieja['name'])))

print('3. Servicio y SLO')
ruta_servicio = BASE + '/services/' + SERVICIO
try:
    servicio = llamar('GET', V3 + ruta_servicio)
except Rechazo as e:
    if e.codigo != 404:
        raise
    servicio = None
if servicio:
    print('   ya existe  servicio: ' + SERVICIO)
else:
    servicio = guardar('servicio', SERVICIO, None,
                       lambda: llamar('POST', V3 + BASE + '/services', leer('slo/servicio.json'),
                                      serviceId=SERVICIO), None)
viejos = []
if servicio:
    viejos = llamar('GET', V3 + ruta_servicio + '/serviceLevelObjectives').get(
        'serviceLevelObjectives', [])
for ident in ('frescura', 'consumo'):
    slo = leer('slo/%s.json' % ident)
    nombre = ruta_servicio + '/serviceLevelObjectives/' + ident
    viejo = next((s for s in viejos if s['name'].endswith('/' + ident)), None)
    guardar('SLO', slo['displayName'], viejo,
            lambda: llamar('POST', V3 + ruta_servicio + '/serviceLevelObjectives', slo,
                           serviceLevelObjectiveId=ident),
            lambda: llamar('PATCH', V3 + viejo['name'], dict(slo, name=viejo['name'])))

print('4. Tablero')
tablero = leer('tablero.json')
tableros = llamar('GET', V1 + BASE + '/dashboards').get('dashboards', [])
viejo = next((t for t in tableros if t.get('displayName') == tablero['displayName']), None)
if SIMULAR:
    try:
        llamar('POST', V1 + BASE + '/dashboards', tablero, validateOnly='true')
        print('   el tablero es valido')
    except Rechazo as e:
        print('   el tablero NO es valido: %s' % e)
        FALLAS.append('tablero')
nuevo = guardar('tablero', tablero['displayName'], viejo,
                lambda: llamar('POST', V1 + BASE + '/dashboards', tablero),
                lambda: llamar('PATCH', V1 + viejo['name'],
                               dict(tablero, name=viejo['name'], etag=viejo['etag'])))

print()
if FALLAS:
    sys.exit('Hubo fallas: ' + ', '.join(FALLAS))
if SIMULAR:
    print('Simulacion: no se cambio nada.')
else:
    consola = 'https://console.cloud.google.com/monitoring/'
    print('Listo.')
    print('Tablero: %sdashboards/builder/%s?project=%s' % (
        consola, nuevo['name'].split('/')[-1], PROYECTO))
    print('Alertas: %salerting/policies?project=%s' % (consola, PROYECTO))
    print('SLO:     %sservices?project=%s' % (consola, PROYECTO))
