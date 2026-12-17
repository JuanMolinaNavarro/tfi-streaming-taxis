"""Pruebas automaticas. Se corren con: python -m unittest -v"""
import json
import unittest

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.test_stream import TestStream
from apache_beam.testing.util import assert_that, equal_to

from apache_beam.transforms.window import TimestampedValue

from pipeline import (
    Deduplicar, MetricasMinuto, Rechazo, ResumenViajes, transformar, validar_mensaje)

BUENO = {
    'ride_id': 'v1', 'point_idx': 0, 'latitude': 40.76176,
    'longitude': -73.99025, 'timestamp': '2026-12-15T17:57:53.46493-05:00',
    'meter_reading': 6.482285, 'meter_increment': 0.015397351,
    'ride_status': 'pickup', 'passenger_count': 1}


def mensaje(**cambios):
    return json.dumps(dict(BUENO, **cambios)).encode('utf-8')


class Validacion(unittest.TestCase):

    def test_mensaje_real_es_valido_y_pasa_a_utc(self):
        e = validar_mensaje(mensaje())
        self.assertEqual(e['evento_ts'], '2026-12-15T22:57:53.464930+00:00')

    def test_siete_pasajeros_no_se_rechaza(self):
        self.assertEqual(validar_mensaje(mensaje(passenger_count=7))['passenger_count'], 7)

    def test_motivos_de_rechazo(self):
        casos = [
            (b'{"ride_id":"x"', 'json_invalido'),
            (b'\xff\xfe', 'json_invalido'),
            (b'[1, 2]', 'json_invalido'),
            (mensaje(meter_reading=None), 'campo_faltante'),
            (mensaje(point_idx='uno'), 'tipo_invalido'),
            (mensaje(passenger_count=True), 'tipo_invalido'),
            (mensaje(latitude=float('nan')), 'tipo_invalido'),
            (mensaje(timestamp='ayer'), 'tipo_invalido'),
            (mensaje(timestamp='2026-12-15T17:57:53'), 'tipo_invalido'),
            (mensaje(ride_status='volando'), 'estado_desconocido'),
            (mensaje(latitude=-34.6, longitude=-58.4), 'fuera_de_nueva_york'),
            (mensaje(meter_reading=-5), 'valor_negativo'),
        ]
        for crudo, motivo in casos:
            with self.subTest(motivo=motivo, crudo=crudo):
                with self.assertRaises(Rechazo) as c:
                    validar_mensaje(crudo)
                self.assertEqual(c.exception.motivo, motivo)


class PipelineCompleto(unittest.TestCase):

    def test_separa_deduplica_y_filtra(self):
        entrada = [
            mensaje(), mensaje(),  # duplicado
            mensaje(point_idx=1, ride_status='enroute'),
            mensaje(point_idx=2, ride_status='dropoff'),
            b'roto']
        with TestPipeline() as p:
            s = transformar(p | beam.Create(entrada))
            assert_that(s['plata'] | 'P' >> beam.Map(lambda e: e['ride_status']),
                        equal_to(['pickup', 'dropoff']), label='plata')
            assert_that(s['errores'] | 'R' >> beam.Map(lambda e: e['motivo']),
                        equal_to(['json_invalido']), label='errores')
            # El duplicado no se cuenta: tres mensajes de un solo viaje
            assert_that(
                s['minuto'] | 'M' >> beam.Map(lambda f: (
                    f['ventana_inicio'], f['viajes_en_curso'], f['mensajes'])),
                equal_to([('2026-12-15T22:57:00+00:00', 1, 3)]), label='minuto')
            assert_that(s['viajes'] | 'V' >> beam.Map(lambda f: f['estado']),
                        equal_to(['completo']), label='viajes')

    def test_duplicados_en_streaming(self):
        def e(punto):
            return {'ride_id': 'v1', 'point_idx': punto, 'ride_status': 'enroute',
                    'evento_ts': '1970-01-01T00:00:%02d+00:00' % (punto * 10)}
        flujo = (
            TestStream()
            .advance_watermark_to(0)
            .add_elements([TimestampedValue(e(1), 10)])
            .add_elements([TimestampedValue(e(1), 10), TimestampedValue(e(2), 20)])
            .advance_watermark_to(300)  # la ventana de e(1) ya cerro
            .add_elements([TimestampedValue(e(1), 10)])   # repetido tardio
            .add_elements([TimestampedValue(e(3), 30)])   # nuevo, pero tardio
            .advance_watermark_to_infinity())
        with TestPipeline(options=PipelineOptions(streaming=True)) as p:
            salida = (p | flujo | Deduplicar()
                      | beam.Map(lambda x, ts=beam.DoFn.TimestampParam:
                                 (x['point_idx'], int(ts))))
            # Cada punto sale una vez y conserva la hora de su evento
            assert_that(salida, equal_to([(1, 10), (2, 20), (3, 30)]))


def evento(viaje, segundo, estado='enroute', pasajeros=1, importe=1.0):
    """Un evento ya validado, con su hora. 'segundo' cuenta desde 1970."""
    return TimestampedValue({
        'ride_id': viaje, 'point_idx': segundo, 'ride_status': estado,
        'evento_ts': '1970-01-01T%02d:%02d:%02d+00:00' % (
            segundo // 3600, segundo // 60 % 60, segundo % 60),
        'latitude': 40.7, 'longitude': -73.9, 'meter_reading': 12.5,
        'meter_increment': importe, 'passenger_count': pasajeros}, segundo)


class CapaOro(unittest.TestCase):

    def test_adelanto_definitivo_tardio_y_descarte(self):
        flujo = (
            TestStream()
            .advance_watermark_to(0)
            .add_elements([evento('a', 5, pasajeros=2), evento('b', 10)])
            .advance_processing_time(20)            # adelanto
            .add_elements([evento('a', 50, pasajeros=2)])
            .advance_watermark_to(70)               # cierra la ventana 0-60
            .add_elements([evento('c', 30)])        # tardio, dentro del margen
            .advance_watermark_to(130)              # vence el margen (60 + 60)
            .add_elements([evento('d', 40)])        # tarde: se descarta
            .advance_watermark_to_infinity())
        with TestPipeline(options=PipelineOptions(streaming=True)) as p:
            salida = p | flujo | MetricasMinuto() | beam.Map(lambda f: (
                f['disparo'], f['numero'], f['viajes_en_curso'],
                f['pasajeros'], f['ingresos'], f['mensajes']))
            assert_that(salida, equal_to([
                ('adelanto', 0, 2, 3, 2.0, 2),
                ('a_tiempo', 1, 2, 3, 3.0, 3),
                ('tardio', 2, 3, 4, 4.0, 4)]))

    def test_resumen_por_viaje(self):
        flujo = (
            TestStream()
            .advance_watermark_to(0)
            .add_elements([evento('completo', 10, 'pickup'),
                           evento('abierto', 20, 'pickup'),
                           evento('empezado', 30, 'dropoff')])
            .advance_watermark_to(400)
            .add_elements([evento('completo', 410, 'dropoff')])
            .advance_watermark_to_infinity())
        with TestPipeline(options=PipelineOptions(streaming=True)) as p:
            salida = p | flujo | ResumenViajes() | beam.Map(lambda f: (
                f['ride_id'], f['estado'], f['duracion_s'], f['tarifa_final']))
            # Cada viaje sale una sola vez
            assert_that(salida, equal_to([
                ('completo', 'completo', 400.0, 12.5),
                ('abierto', 'sin_fin', None, None),
                ('empezado', 'sin_inicio', None, 12.5)]))

    def test_viaje_de_mas_de_una_hora_no_se_parte(self):
        flujo = (
            TestStream()
            .advance_watermark_to(0)
            .add_elements([evento('largo', 10, 'pickup')])
            .advance_watermark_to(5000)
            .add_elements([evento('largo', 6010, 'dropoff')])
            .advance_watermark_to_infinity())
        with TestPipeline(options=PipelineOptions(streaming=True)) as p:
            salida = p | flujo | ResumenViajes() | beam.Map(
                lambda f: (f['ride_id'], f['estado'], f['duracion_s']))
            assert_that(salida, equal_to([('largo', 'completo', 6000.0)]))


if __name__ == '__main__':
    unittest.main()
