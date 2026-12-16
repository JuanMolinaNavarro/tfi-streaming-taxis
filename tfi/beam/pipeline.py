"""Pipeline de viajes de taxi. Valida, deduplica y escribe plata y errores.

    Pub/Sub -> Validar -> Deduplicar -> solo pickup y dropoff -> taxi_plata.eventos_viaje
                  |
                  +-> rechazados, con su motivo -> taxi_bronce.errores

Prueba local, sin gastar:
    python pipeline.py --archivo datos/prueba_local.jsonl

En Dataflow se lanza con tfi/despliegue/encender.sh
"""
import argparse
import json
import logging
import math
from datetime import datetime, timezone

import apache_beam as beam
from apache_beam.metrics import Metrics
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions
from apache_beam.transforms import trigger, window

ESTADOS = ('pickup', 'enroute', 'dropoff')
TEXTOS = ('ride_id', 'timestamp', 'ride_status')
ENTEROS = ('point_idx', 'passenger_count')
DECIMALES = ('latitude', 'longitude', 'meter_reading', 'meter_increment')

# Caja aproximada de Nueva York, la misma que se uso al medir la muestra
LAT_MIN, LAT_MAX = 40.4, 41.1
LON_MIN, LON_MAX = -74.3, -73.6

# Los duplicados se buscan dentro de ventanas de 1 minuto. Cada ventana se
# recuerda 10 minutos mas, para reconocer los repetidos que llegan tarde.
VENTANA_DEDUP = 60
MEMORIA_DEDUP = 600


class Rechazo(Exception):
    """Mensaje invalido. 'motivo' es un codigo fijo, para poder agrupar en SQL."""

    def __init__(self, motivo, detalle):
        super().__init__(detalle)
        self.motivo = motivo
        self.detalle = detalle


def validar_mensaje(crudo):
    """Recibe los bytes del mensaje. Devuelve el evento o lanza Rechazo."""
    try:
        e = json.loads(crudo.decode('utf-8'))
    except ValueError as ex:
        raise Rechazo('json_invalido', str(ex))
    if not isinstance(e, dict):
        raise Rechazo('json_invalido', 'el mensaje no es un objeto JSON')

    for campo in TEXTOS + ENTEROS + DECIMALES:
        if e.get(campo) is None:
            raise Rechazo('campo_faltante', campo)

    for campo in TEXTOS:
        if not isinstance(e[campo], str) or not e[campo]:
            raise Rechazo('tipo_invalido', campo)
    for campo in ENTEROS:
        # En Python True cuenta como entero, por eso se compara el tipo exacto
        if type(e[campo]) is not int:
            raise Rechazo('tipo_invalido', campo)
    for campo in DECIMALES:
        if type(e[campo]) not in (int, float) or not math.isfinite(e[campo]):
            raise Rechazo('tipo_invalido', campo)

    try:
        hora = datetime.fromisoformat(e['timestamp'])
    except ValueError:
        raise Rechazo('tipo_invalido', 'timestamp')
    if hora.tzinfo is None:
        raise Rechazo('tipo_invalido', 'timestamp sin huso horario')

    if e['ride_status'] not in ESTADOS:
        raise Rechazo('estado_desconocido', e['ride_status'])
    if not (LAT_MIN <= e['latitude'] <= LAT_MAX
            and LON_MIN <= e['longitude'] <= LON_MAX):
        raise Rechazo('fuera_de_nueva_york',
                      '%s, %s' % (e['latitude'], e['longitude']))
    for campo in ('meter_reading', 'meter_increment', 'passenger_count', 'point_idx'):
        if e[campo] < 0:
            raise Rechazo('valor_negativo', campo)

    return {
        'ride_id': e['ride_id'],
        'point_idx': e['point_idx'],
        'ride_status': e['ride_status'],
        'evento_ts': hora.astimezone(timezone.utc).isoformat(),
        'latitude': float(e['latitude']),
        'longitude': float(e['longitude']),
        'meter_reading': float(e['meter_reading']),
        'meter_increment': float(e['meter_increment']),
        'passenger_count': e['passenger_count'],
    }


def ahora():
    return datetime.now(timezone.utc).isoformat()


class Validar(beam.DoFn):
    """Separa los mensajes en dos salidas: los validos y 'errores'."""

    def __init__(self):
        self.validos = Metrics.counter('taxi', 'validos')
        self.invalidos = Metrics.counter('taxi', 'invalidos')

    def process(self, crudo):
        try:
            evento = validar_mensaje(crudo)
        except Rechazo as r:
            self.invalidos.inc()
            yield beam.pvalue.TaggedOutput('errores', {
                'ingreso_ts': ahora(),
                'motivo': r.motivo,
                'detalle': r.detalle,
                'crudo': crudo.decode('utf-8', errors='replace'),
            })
            return
        self.validos.inc()
        yield evento


def clave(e):
    """Identifica a un evento. Dos mensajes con la misma clave son duplicados."""
    return '%s|%s|%s' % (e['ride_id'], e['point_idx'], e['ride_status'])


class PrimeraAparicion(beam.DoFn):
    """Deja pasar el primer evento de cada clave y cuenta los repetidos."""

    def __init__(self):
        self.duplicados = Metrics.counter('taxi', 'duplicados')

    def process(self, par, pane=beam.DoFn.PaneInfoParam):
        eventos = list(par[1])
        if pane.is_first:
            e = eventos[0]
            # Se vuelve a poner la hora del evento: agrupar puede cambiarla si llego tarde
            hora = datetime.fromisoformat(e['evento_ts']).timestamp()
            yield window.TimestampedValue(e, hora)
            repetidos = len(eventos) - 1
        else:
            repetidos = len(eventos)
        if repetidos:
            self.duplicados.inc(repetidos)


class Deduplicar(beam.PTransform):
    """Elimina eventos repetidos agrupando por clave.

    El grupo se emite apenas llega el primer evento, sin esperar a que cierre
    la ventana, asi que no agrega demora. Si despues llega un repetido, el grupo
    se emite de nuevo y PrimeraAparicion lo descarta.

    La memoria de claves la maneja GroupByKey. Guardarla en un DoFn con estado
    propio obliga a una consulta remota por evento y no alcanza para este volumen.
    """

    def expand(self, eventos):
        return (
            eventos
            | 'Clave' >> beam.Map(lambda e: (clave(e), e))
            | 'Ventana' >> beam.WindowInto(
                window.FixedWindows(VENTANA_DEDUP),
                trigger=trigger.Repeatedly(trigger.AfterCount(1)),
                accumulation_mode=trigger.AccumulationMode.DISCARDING,
                timestamp_combiner=window.TimestampCombiner.OUTPUT_AT_EARLIEST,
                allowed_lateness=MEMORIA_DEDUP)
            | 'Agrupar' >> beam.GroupByKey()
            | 'PrimeraAparicion' >> beam.ParDo(PrimeraAparicion())
            | 'SinVentana' >> beam.WindowInto(
                window.GlobalWindows(),
                trigger=trigger.Repeatedly(trigger.AfterCount(1)),
                accumulation_mode=trigger.AccumulationMode.DISCARDING))


class FilaPlata(beam.DoFn):
    """Agrega la hora de ingreso, para medir despues la latencia."""

    def __init__(self):
        self.filas = Metrics.counter('taxi', 'filas_plata')

    def process(self, e):
        self.filas.inc()
        yield dict(e, ingreso_ts=ahora())


def transformar(mensajes):
    """Logica del pipeline, igual en la prueba local y en Dataflow.

    Devuelve (eventos, plata, errores). 'eventos' incluye los enroute y es
    lo que va a usar la capa oro.
    """
    r = mensajes | 'Validar' >> beam.ParDo(Validar()).with_outputs(
        'errores', main='validos')
    eventos = r.validos | 'Deduplicar' >> Deduplicar()
    plata = (
        eventos
        | 'SoloInicioYFin' >> beam.Filter(lambda e: e['ride_status'] != 'enroute')
        | 'FilaPlata' >> beam.ParDo(FilaPlata()))
    return eventos, plata, r.errores


def escribir(filas, nombre, tabla):
    """Inserta en una tabla que ya existe (se crean con sql/01_tablas.sql)."""
    filas | nombre >> beam.io.WriteToBigQuery(
        tabla,
        method=beam.io.WriteToBigQuery.Method.STREAMING_INSERTS,
        create_disposition=beam.io.BigQueryDisposition.CREATE_NEVER,
        write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
        insert_retry_strategy='RETRY_ON_TRANSIENT_ERROR')


def correr_local(archivo, opciones):
    """Lee un archivo, muestra las dos salidas y los contadores."""
    p = beam.Pipeline(options=opciones)
    mensajes = (
        p
        | 'LeerArchivo' >> beam.io.ReadFromText(archivo)
        | 'ABytes' >> beam.Map(lambda linea: linea.encode('utf-8')))
    _, plata, errores = transformar(mensajes)
    plata | 'VerPlata' >> beam.Map(
        lambda f: print('PLATA   %-8s %s' % (f['ride_status'], f['ride_id'])))
    errores | 'VerErrores' >> beam.Map(
        lambda f: print('ERROR   %-20s %s' % (f['motivo'], f['detalle'])))
    resultado = p.run()
    resultado.wait_until_finish()
    print('\nContadores')
    for c in sorted(resultado.metrics().query()['counters'],
                    key=lambda c: c.key.metric.name):
        if c.key.metric.namespace == 'taxi':
            print('  %-12s %s' % (c.key.metric.name, c.result))


def correr_streaming(args, opciones):
    """Lee de Pub/Sub y escribe en BigQuery."""
    opciones.view_as(StandardOptions).streaming = True
    p = beam.Pipeline(options=opciones)

    # timestamp_attribute hace que Beam use la hora del evento, no la de llegada
    mensajes = p | 'LeerTaxis' >> beam.io.ReadFromPubSub(
        subscription=args.suscripcion, timestamp_attribute=args.atributo_hora)
    if args.suscripcion_pruebas:
        pruebas = p | 'LeerPruebas' >> beam.io.ReadFromPubSub(
            subscription=args.suscripcion_pruebas,
            timestamp_attribute=args.atributo_hora)
        mensajes = (mensajes, pruebas) | 'Unir' >> beam.Flatten()

    _, plata, errores = transformar(mensajes)
    escribir(plata, 'EscribirPlata', args.tabla_plata)
    escribir(errores, 'EscribirErrores', args.tabla_errores)
    p.run()  # No espera: en Dataflow el job sigue solo en la nube


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument('--archivo', help='Prueba local con un archivo de mensajes')
    ap.add_argument('--suscripcion', help='projects/P/subscriptions/S')
    ap.add_argument('--suscripcion_pruebas', help='Segunda entrada, opcional')
    ap.add_argument('--atributo_hora', default='ts')
    ap.add_argument('--tabla_plata', help='PROYECTO:taxi_plata.eventos_viaje')
    ap.add_argument('--tabla_errores', help='PROYECTO:taxi_bronce.errores')
    args, resto = ap.parse_known_args(argv)

    opciones = PipelineOptions(resto, save_main_session=True)
    if args.archivo:
        correr_local(args.archivo, opciones)
        return
    if not (args.suscripcion and args.tabla_plata and args.tabla_errores):
        ap.error('faltan --suscripcion, --tabla_plata y --tabla_errores')
    correr_streaming(args, opciones)


if __name__ == '__main__':
    logging.getLogger().setLevel(logging.INFO)
    main()
