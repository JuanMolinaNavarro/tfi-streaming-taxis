"""Pipeline de viajes de taxi. Valida, deduplica y escribe plata, oro y errores.

    Pub/Sub -> Validar -> Deduplicar -+-> ventanas de 1 minuto -> taxi_oro.metricas_minuto
                  |                   |
                  |                   +-> solo pickup y dropoff -> taxi_plata.eventos_viaje
                  |                                  |
                  |                                  +-> sesion por viaje -> taxi_oro.viajes
                  +-> rechazados, con su motivo -> taxi_bronce.errores

Prueba local, sin gastar:
    python pipeline.py --archivo datos/prueba_local.jsonl

En Dataflow se lanza con tfi/despliegue/encender.sh
"""
import argparse
import hashlib
import json
import logging
import math
import time
import zlib
from datetime import datetime, timezone
from typing import Tuple

import apache_beam as beam
from apache_beam.coders import BytesCoder, VarIntCoder
from apache_beam.metrics import Metrics
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions
from apache_beam.transforms import trigger, window
from apache_beam.transforms.userstate import BagStateSpec, ReadModifyWriteStateSpec
from apache_beam.utils.windowed_value import PaneInfoTiming, WindowedValue

ESTADOS = ('pickup', 'enroute', 'dropoff')
TEXTOS = ('ride_id', 'timestamp', 'ride_status')
ENTEROS = ('point_idx', 'passenger_count')
DECIMALES = ('latitude', 'longitude', 'meter_reading', 'meter_increment')

# Caja aproximada de Nueva York, la misma que se uso al medir la muestra
LAT_MIN, LAT_MAX = 40.4, 41.1
LON_MIN, LON_MAX = -74.3, -73.6

# Los eventos se reparten en pocos grupos para deduplicarlos. Dataflow abre un
# lote de trabajo por clave: con una clave por evento, abrir lotes cuesta mas
# que procesar los datos y el pipeline se atrasa.
GRUPOS_DEDUP = 8
# Un duplicado tiene la misma hora de evento, asi que cae en la misma ventana.
# Cada ventana se recuerda 10 minutos mas, para los repetidos que llegan tarde.
VENTANA_DEDUP = 10
MEMORIA_DEDUP = 600

# Metricas por minuto. La ventana sigue abierta un minuto mas para los tardios (R4).
VENTANA_MINUTO = 60
RETRASO_PERMITIDO = 60
ADELANTO_CADA = 15  # segundos entre resultados parciales, para cumplir R1

# Un viaje se da por incompleto si pasan dos horas sin que llegue su otro extremo.
# Con una hora se partian en dos los viajes largos: 167 de 24.142
PAUSA_SESION = 7200

DISPAROS = {PaneInfoTiming.EARLY: 'adelanto', PaneInfoTiming.LATE: 'tardio'}

# Rechazos que se anotan en el registro por cada lote de trabajo
REGISTROS_POR_LOTE = 5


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


def registrar(nivel, evento, **datos):
    """Registro estructurado: una linea JSON, para filtrar en Cloud Logging.

    En Dataflow queda en jsonPayload.message, junto al job, el worker y el paso.
    """
    logging.log(nivel, json.dumps(dict(evento=evento, **datos)))


def a_segundos(iso):
    return datetime.fromisoformat(iso).timestamp()


class Validar(beam.DoFn):
    """Separa los mensajes en dos salidas: los validos y 'errores'."""

    def __init__(self):
        self.validos = Metrics.counter('taxi', 'validos')
        self.invalidos = Metrics.counter('taxi', 'invalidos')

    def start_bundle(self):
        self.registrados = 0

    def process(self, crudo):
        try:
            evento = validar_mensaje(crudo)
        except Rechazo as r:
            self.invalidos.inc()
            # Todos los rechazos van a la tabla de errores. Al registro va una
            # muestra, para que una tanda de mensajes rotos no lo inunde
            if self.registrados < REGISTROS_POR_LOTE:
                self.registrados += 1
                registrar(logging.WARNING, 'rechazo', motivo=r.motivo, detalle=r.detalle)
            yield beam.pvalue.TaggedOutput('errores', {
                'ingreso_ts': ahora(),
                'motivo': r.motivo,
                'detalle': r.detalle,
                'crudo': crudo.decode('utf-8', errors='replace'),
            })
            return
        self.validos.inc()
        # Asigna la hora del evento. En Pub/Sub ya viene; en un archivo, no
        yield window.TimestampedValue(evento, a_segundos(evento['evento_ts']))


def clave(e):
    """Identifica a un evento. Dos mensajes con la misma clave son duplicados."""
    return '%s|%s|%s' % (e['ride_id'], e['point_idx'], e['ride_status'])


def con_grupo(e):
    """Los repetidos de un evento van siempre al mismo grupo."""
    return zlib.crc32(clave(e).encode('utf-8')) % GRUPOS_DEDUP, e


class PrimeraAparicion(beam.DoFn):
    """Deja pasar la primera aparicion de cada evento y descarta las demas.

    Por cada grupo y ventana guarda una huella de 8 bytes de los eventos vistos.
    La lee una sola vez por lote, no una vez por evento. Beam la borra sola
    cuando vence la ventana.
    """
    VISTOS = BagStateSpec('vistos', BytesCoder())

    def __init__(self):
        self.duplicados = Metrics.counter('taxi', 'duplicados')

    def start_bundle(self):
        self.lote = {}

    def process(self, par,
                ventana=beam.DoFn.WindowParam,
                vistos=beam.DoFn.StateParam(VISTOS)):
        grupo, e = par
        if (grupo, ventana) not in self.lote:
            self.lote[grupo, ventana] = set(vistos.read())
        conocidas = self.lote[grupo, ventana]

        huella = hashlib.blake2b(clave(e).encode('utf-8'), digest_size=8).digest()
        if huella in conocidas:
            self.duplicados.inc()
            return
        conocidas.add(huella)
        vistos.add(huella)
        yield e


def sin_ventana():
    """Vuelve a la ventana global, para escribir cada fila apenas sale."""
    return beam.WindowInto(
        window.GlobalWindows(),
        trigger=trigger.Repeatedly(trigger.AfterCount(1)),
        accumulation_mode=trigger.AccumulationMode.DISCARDING)


class Deduplicar(beam.PTransform):
    """Elimina eventos repetidos, sin agregar demora."""

    def expand(self, eventos):
        return (
            eventos
            | 'Grupo' >> beam.Map(con_grupo).with_output_types(Tuple[int, dict])
            | 'Ventana' >> beam.WindowInto(
                window.FixedWindows(VENTANA_DEDUP),
                allowed_lateness=MEMORIA_DEDUP)
            | 'PrimeraAparicion' >> beam.ParDo(PrimeraAparicion())
            | 'SinVentana' >> sin_ventana())


class FilaPlata(beam.DoFn):
    """Agrega la hora de ingreso, para medir despues la latencia."""

    def __init__(self):
        self.filas = Metrics.counter('taxi', 'filas_plata')

    def process(self, e):
        self.filas.inc()
        yield dict(e, ingreso_ts=ahora())


class ResumirLote(beam.DoFn):
    """Suma los eventos de cada lote antes de mandarlos a la ventana.

    Asi viaja un resumen por lote y no un elemento por evento.
    """

    def start_bundle(self):
        self.lote = {}

    def process(self, e, ventana=beam.DoFn.WindowParam):
        r = self.lote.setdefault(
            ventana, {'viajes': {}, 'ingresos': 0.0, 'mensajes': 0, 'ultimo': ''})
        r['viajes'][e['ride_id']] = e['passenger_count']
        r['ingresos'] += e['meter_increment']
        r['mensajes'] += 1
        r['ultimo'] = max(r['ultimo'], e['evento_ts'])

    def finish_bundle(self):
        for ventana, r in self.lote.items():
            yield WindowedValue(('total', r), ventana.max_timestamp(), [ventana])


class FilaMinuto(beam.DoFn):
    """Une los resumenes de una ventana. Sale una fila por cada disparo."""
    CONTADOS = ReadModifyWriteStateSpec('contados', VarIntCoder())

    def __init__(self):
        self.tardios = Metrics.counter('taxi', 'tardios')

    def process(self, par,
                ventana=beam.DoFn.WindowParam,
                panel=beam.DoFn.PaneInfoParam,
                contados=beam.DoFn.StateParam(CONTADOS)):
        viajes, ingresos, mensajes, ultimo = {}, 0.0, 0, ''
        for r in par[1]:
            viajes.update(r['viajes'])
            ingresos += r['ingresos']
            mensajes += r['mensajes']
            ultimo = max(ultimo, r['ultimo'])

        inicio = ventana.start.to_utc_datetime(has_tz=True).isoformat()
        # Cada disparo trae el total de la ventana: los tardios son la diferencia
        if panel.timing == PaneInfoTiming.LATE:
            nuevos = mensajes - (contados.read() or 0)
            self.tardios.inc(nuevos)
            if nuevos > 0:
                registrar(logging.WARNING, 'datos_tardios', ventana=inicio, mensajes=nuevos)
        elif panel.timing == PaneInfoTiming.ON_TIME:
            registrar(
                logging.INFO, 'minuto_cerrado', ventana=inicio, mensajes=mensajes,
                viajes_en_curso=len(viajes),
                retraso_s=round(time.time() - float(ventana.end), 1))
        contados.write(mensajes)

        yield {
            'ventana_inicio': inicio,
            'disparo': DISPAROS.get(panel.timing, 'a_tiempo'),
            'numero': panel.index,
            'viajes_en_curso': len(viajes),
            'pasajeros': sum(viajes.values()),
            'ingresos': round(ingresos, 2),
            'mensajes': mensajes,
            'ultimo_evento_ts': ultimo,
            'procesado_ts': ahora(),
        }


class MetricasMinuto(beam.PTransform):
    """Viajes en curso, pasajeros e ingresos en ventanas fijas de un minuto."""

    def expand(self, eventos):
        return (
            eventos
            | 'PorMinuto' >> beam.WindowInto(
                window.FixedWindows(VENTANA_MINUTO),
                # Adelantos cada 15 s, el definitivo cuando la marca de agua pasa
                # el fin de la ventana, y una correccion por cada tardio
                trigger=trigger.AfterWatermark(
                    early=trigger.AfterProcessingTime(ADELANTO_CADA),
                    late=trigger.AfterCount(1)),
                accumulation_mode=trigger.AccumulationMode.ACCUMULATING,
                allowed_lateness=RETRASO_PERMITIDO)
            | 'ResumirLote' >> beam.ParDo(ResumirLote()).with_output_types(
                Tuple[str, dict])
            | 'JuntarMinuto' >> beam.GroupByKey()
            | 'FilaMinuto' >> beam.ParDo(FilaMinuto())
            | 'SinVentana' >> sin_ventana())


class FilaViaje(beam.DoFn):
    """Arma el resumen de un viaje con su inicio y su fin."""

    def process(self, par, panel=beam.DoFn.PaneInfoParam):
        # El viaje completo ya salio por adelantado: el cierre lo repetiria
        if panel.index > 0:
            return
        ride_id, eventos = par
        por_estado = {e['ride_status']: e for e in eventos}
        ini, fin = por_estado.get('pickup'), por_estado.get('dropoff')
        yield {
            'ride_id': ride_id,
            'estado': ('completo' if ini and fin else
                       'sin_fin' if ini else 'sin_inicio'),
            'inicio_ts': ini and ini['evento_ts'],
            'fin_ts': fin and fin['evento_ts'],
            'duracion_s': (ini and fin and round(
                a_segundos(fin['evento_ts']) - a_segundos(ini['evento_ts']), 1)),
            'tarifa_final': fin and round(fin['meter_reading'], 2),
            'pasajeros': (fin or ini)['passenger_count'],
            'origen_lat': ini and ini['latitude'],
            'origen_lon': ini and ini['longitude'],
            'destino_lat': fin and fin['latitude'],
            'destino_lon': fin and fin['longitude'],
            'procesado_ts': ahora(),
        }


class ResumenViajes(beam.PTransform):
    """Un resumen por viaje, con ventanas de sesion por ride_id."""

    def expand(self, inicio_y_fin):
        return (
            inicio_y_fin
            | 'PorViaje' >> beam.Map(
                lambda e: (e['ride_id'], e)).with_output_types(Tuple[str, dict])
            | 'Sesion' >> beam.WindowInto(
                window.Sessions(PAUSA_SESION),
                # Sale apenas estan los dos extremos, sin esperar el cierre
                trigger=trigger.AfterWatermark(early=trigger.AfterCount(2)),
                accumulation_mode=trigger.AccumulationMode.ACCUMULATING)
            | 'JuntarViaje' >> beam.GroupByKey()
            | 'FilaViaje' >> beam.ParDo(FilaViaje())
            | 'SinVentana' >> sin_ventana())


def transformar(mensajes):
    """Logica del pipeline, igual en la prueba local y en Dataflow.

    Devuelve un diccionario con las cuatro salidas.
    """
    r = mensajes | 'Validar' >> beam.ParDo(Validar()).with_outputs(
        'errores', main='validos')
    eventos = r.validos | 'Deduplicar' >> Deduplicar()
    inicio_y_fin = eventos | 'SoloInicioYFin' >> beam.Filter(
        lambda e: e['ride_status'] != 'enroute')
    return {
        'errores': r.errores,
        'plata': inicio_y_fin | 'FilaPlata' >> beam.ParDo(FilaPlata()),
        'minuto': eventos | 'MetricasMinuto' >> MetricasMinuto(),
        'viajes': inicio_y_fin | 'ResumenViajes' >> ResumenViajes(),
    }


def escribir(filas, nombre, tabla):
    """Inserta en una tabla que ya existe (se crean con sql/01_tablas.sql)."""
    filas | nombre >> beam.io.WriteToBigQuery(
        tabla,
        method=beam.io.WriteToBigQuery.Method.STREAMING_INSERTS,
        create_disposition=beam.io.BigQueryDisposition.CREATE_NEVER,
        write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
        insert_retry_strategy='RETRY_ON_TRANSIENT_ERROR')


def correr_local(archivo, opciones):
    """Lee un archivo, muestra las cuatro salidas y los contadores."""
    p = beam.Pipeline(options=opciones)
    mensajes = (
        p
        | 'LeerArchivo' >> beam.io.ReadFromText(archivo)
        | 'ABytes' >> beam.Map(lambda linea: linea.encode('utf-8')))
    salidas = transformar(mensajes)
    salidas['plata'] | 'VerPlata' >> beam.Map(
        lambda f: print('PLATA   %-8s %s' % (f['ride_status'], f['ride_id'])))
    salidas['errores'] | 'VerErrores' >> beam.Map(
        lambda f: print('ERROR   %-20s %s' % (f['motivo'], f['detalle'])))
    salidas['minuto'] | 'VerMinuto' >> beam.Map(
        lambda f: print('MINUTO  %s  viajes %s  pasajeros %s  ingresos %s' % (
            f['ventana_inicio'][11:16], f['viajes_en_curso'], f['pasajeros'],
            f['ingresos'])))
    salidas['viajes'] | 'VerViajes' >> beam.Map(
        lambda f: print('VIAJE   %-10s %s  duracion %s s  tarifa %s' % (
            f['estado'], f['ride_id'], f['duracion_s'], f['tarifa_final'])))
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

    salidas = transformar(mensajes)
    escribir(salidas['plata'], 'EscribirPlata', args.tabla_plata)
    escribir(salidas['errores'], 'EscribirErrores', args.tabla_errores)
    escribir(salidas['minuto'], 'EscribirMinuto', args.tabla_minuto)
    escribir(salidas['viajes'], 'EscribirViajes', args.tabla_viajes)
    p.run()  # No espera: en Dataflow el job sigue solo en la nube


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument('--archivo', help='Prueba local con un archivo de mensajes')
    ap.add_argument('--suscripcion', help='projects/P/subscriptions/S')
    ap.add_argument('--suscripcion_pruebas', help='Segunda entrada, opcional')
    ap.add_argument('--atributo_hora', default='ts')
    ap.add_argument('--tabla_plata', help='PROYECTO:taxi_plata.eventos_viaje')
    ap.add_argument('--tabla_errores', help='PROYECTO:taxi_bronce.errores')
    ap.add_argument('--tabla_minuto', help='PROYECTO:taxi_oro.metricas_minuto')
    ap.add_argument('--tabla_viajes', help='PROYECTO:taxi_oro.viajes')
    args, resto = ap.parse_known_args(argv)

    opciones = PipelineOptions(resto, save_main_session=True)
    if args.archivo:
        correr_local(args.archivo, opciones)
        return
    if not (args.suscripcion and args.tabla_plata and args.tabla_errores
            and args.tabla_minuto and args.tabla_viajes):
        ap.error('faltan --suscripcion o alguna de las cuatro tablas')
    correr_streaming(args, opciones)


if __name__ == '__main__':
    logging.getLogger().setLevel(logging.INFO)
    main()
