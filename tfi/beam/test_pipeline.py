"""Pruebas automaticas. Se corren con: python -m unittest -v"""
import json
import unittest

import apache_beam as beam
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.util import assert_that, equal_to

from pipeline import Rechazo, transformar, validar_mensaje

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
            eventos, plata, errores = transformar(p | beam.Create(entrada))
            assert_that(eventos | 'E' >> beam.Map(lambda e: e['point_idx']),
                        equal_to([0, 1, 2]), label='eventos')
            assert_that(plata | 'P' >> beam.Map(lambda e: e['ride_status']),
                        equal_to(['pickup', 'dropoff']), label='plata')
            assert_that(errores | 'R' >> beam.Map(lambda e: e['motivo']),
                        equal_to(['json_invalido']), label='errores')


if __name__ == '__main__':
    unittest.main()
