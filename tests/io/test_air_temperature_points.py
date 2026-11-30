"""Tests for temperature station input to the point-to-grid process."""

import unittest
from unittest.mock import patch

import numpy as np
import pandas as pd
import xarray as xr

from shybox.processing_points_toolkit.points_adapter import exec_interpolate_points_air_temperature


class TestAirTemperaturePoints(unittest.TestCase):
    def setUp(self):
        self.time = pd.Timestamp('2026-11-29 13:00')
        other_hour = self.time + pd.Timedelta(hours=1)
        self.points = pd.DataFrame({
            'station_id': [1000, 1020, 1040, 1000],
            'longitude': [7.1, 7.2, 7.3, 7.1],
            'latitude': [45.6, 45.7, 45.8, 45.6],
            'station_name': ['Arvier', 'Aymavilles', 'Bionaz', 'Arvier'],
            'value': [-0.7, 5.3, -9999, 99],
        }, index=pd.DatetimeIndex([self.time] * 3 + [other_hour], name='time'))
        self.terrain = xr.DataArray(
            [[1000, 1100], [1200, 1300]], dims=('latitude', 'longitude'),
            coords={'latitude': [45.6, 45.7], 'longitude': [7.1, 7.2]},
        )
        logger = patch('shybox.logging_toolkit.lib_logging_utils._get_default_log')
        logger.start()
        self.addCleanup(logger.stop)

    def run_process(self, data, code=None, **kwargs):
        return exec_interpolate_points_air_temperature(
            {'data': data, 'code': code}, time=self.time, terrain=self.terrain,
            variable_in={'datasets': {'mapping': {'data': 'data'}}},
            variable_out={'results': {'mapping': {'data': 'air_temperature'}}},
            **kwargs,
        )['air_temperature']

    @patch('shybox.processing_points_toolkit.points_adapter.interpolate_points2grid_base', return_value=np.ones((2, 2)))
    def test_long_rows_use_the_configured_value_and_coordinates_without_optional_codes(self, interpolate):
        result = self.run_process(self.points, variable_name_in='value', variable_name_out='air_temperature')

        values, longitude, latitude = interpolate.call_args.args
        np.testing.assert_array_equal(values, [-0.7, 5.3])
        np.testing.assert_array_equal(longitude, [7.1, 7.2])
        np.testing.assert_array_equal(latitude, [45.6, 45.7])
        self.assertEqual(result.name, 'air_temperature')

    @patch('shybox.processing_points_toolkit.points_adapter.interpolate_points2grid_base', return_value=np.ones((2, 2)))
    @patch('shybox.processing_points_toolkit.points_adapter.plot_data')
    def test_debug_results_displays_the_interpolated_grid(self, plot, interpolate):
        self.run_process(self.points, variable_name_in='value')
        plot.assert_not_called()

        result = self.run_process(self.points, variable_name_in='value', debug_results=True)

        plot.assert_called_once_with(
            result, title='Interpolated air temperature | 2026-11-29 13:00', plot_block=True,
        )

    @patch('shybox.processing_points_toolkit.points_adapter.interpolate_points2grid_base', return_value=np.ones((2, 2)))
    def test_mandatory_codes_align_by_station_id_and_use_embedded_codes(self, interpolate):
        data = self.points.assign(flag=[-9999, np.nan, 0, 0])
        code = pd.DataFrame({'time': [self.time, self.time], 'station_id': [1020, 1000], 'flag': [np.inf, 0]})

        self.run_process(data, code, variable_name_in='value', code_name_in='flag', code_mandatory=True)

        np.testing.assert_array_equal(interpolate.call_args.args[0], [-0.7])

    def test_unavailable_requested_fields_follow_the_mandatory_settings(self):
        with self.assertRaisesRegex(RuntimeError, "Dataset 'data'.*'data'"):
            self.run_process(self.points)
        self.assertIsNone(self.run_process(self.points, data_mandatory=False))

        with self.assertRaisesRegex(RuntimeError, "Dataset 'code'.*'code'"):
            self.run_process(self.points, variable_name_in='value', code_mandatory=True)

    @patch('shybox.processing_points_toolkit.points_adapter.interpolate_points2grid_base', return_value=np.ones((2, 2)))
    def test_legacy_wide_station_data_uses_registry_coordinates(self, interpolate):
        values = pd.DataFrame({'Arvier:1000': [-0.7], 'Aymavilles:1020': [5.3]}, index=[self.time])
        codes = pd.DataFrame({'Aymavilles:1020': [0]}, index=[self.time])
        registry = pd.DataFrame({'code': [1000, 1020], 'longitude': [7.1, 7.2], 'latitude': [45.6, 45.7]})

        self.run_process(values, codes, registry=registry, code_mandatory=True)

        for selected, expected in zip(interpolate.call_args.args, ([5.3], [7.2], [45.7])):
            np.testing.assert_array_equal(selected, expected)
