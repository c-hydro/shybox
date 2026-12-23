"""Tests for temperature station input to the point-to-grid process."""

import unittest
from unittest.mock import patch

import numpy as np
import pandas as pd
import xarray as xr

from shybox.orchestrator_toolkit.lib_orchestrator_utils_discovery import find_process_module
from shybox.processing_points_toolkit.points_to_grid_adapter import exec_interpolate_points_air_temperature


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

    def run_process(self, data, code=None, terrain=None, debug_results=False, **kwargs):
        return exec_interpolate_points_air_temperature(
            {'data': data, 'code': code}, time=self.time, terrain=self.terrain if terrain is None else terrain,
            variable_in={'datasets': {'mapping': {'data': 'data'}}},
            variable_out={'results': {'mapping': {'data': 'air_temperature'}}},
            debug_results=debug_results,
            **kwargs,
        )['air_temperature']

    @patch('shybox.processing_points_toolkit.points_to_grid_adapter.interpolate_points2grid_base', return_value=np.ones((2, 2)))
    def test_long_rows_use_the_configured_value_and_coordinates_without_optional_codes(self, interpolate):
        result = self.run_process(self.points, variable_name_in='value', variable_name_out='air_temperature')

        values, longitude, latitude = interpolate.call_args.args
        np.testing.assert_array_equal(values, [-0.7, 5.3])
        np.testing.assert_array_equal(longitude, [7.1, 7.2])
        np.testing.assert_array_equal(latitude, [45.6, 45.7])
        self.assertEqual(result.name, 'air_temperature')

    @patch('shybox.processing_points_toolkit.points_to_grid_adapter.interpolate_points2grid_base', return_value=np.ones((2, 2)))
    @patch('shybox.processing_points_toolkit.points_to_grid_adapter.plot_data')
    def test_debug_results_displays_the_interpolated_grid(self, plot, interpolate):
        self.run_process(self.points, variable_name_in='value')
        plot.assert_not_called()

        result = self.run_process(self.points, variable_name_in='value', debug_results=True)

        plot.assert_called_once_with(
            result, title='Interpolated air temperature | 2026-11-29 13:00', plot_block=True,
        )

    @patch('shybox.processing_points_toolkit.points_to_grid_adapter.interpolate_points2grid_base', return_value=np.ones((2, 2)))
    def test_mandatory_codes_align_by_station_id_and_use_embedded_codes(self, interpolate):
        data = self.points.assign(flag=[-9999, np.nan, 0, 0])
        code = pd.DataFrame({'time': [self.time, self.time], 'station_id': [1020, 1000], 'flag': [np.inf, 0]})

        self.run_process(data, code, variable_name_in='value', code_name_in='flag', code_mandatory=True)

        np.testing.assert_array_equal(interpolate.call_args.args[0], [-0.7])

    @patch('shybox.processing_points_toolkit.points_to_grid_adapter.interpolate_points2grid_base', return_value=np.ones((2, 2)))
    def test_optional_codes_only_filter_stations_with_usable_flags(self, interpolate):
        for code, expected in [
            (pd.DataFrame(), [-0.7, 5.3]),
            (pd.DataFrame({'time': [self.time], 'station_id': [1000], 'code': [-9999]}), [-0.7, 5.3]),
            (pd.DataFrame({'time': [self.time], 'station_id': [1000], 'code': [9]}), [5.3]),
        ]:
            with self.subTest(expected=expected):
                self.run_process(self.points, code, variable_name_in='value')
                np.testing.assert_array_equal(interpolate.call_args.args[0], expected)

    def test_unavailable_requested_fields_follow_the_mandatory_settings(self):
        with self.assertRaisesRegex(RuntimeError, "Dataset 'data'.*'data'"):
            self.run_process(self.points)
        self.assertIsNone(self.run_process(self.points, data_mandatory=False))

        with self.assertRaisesRegex(RuntimeError, "Dataset 'code'.*'code'"):
            self.run_process(self.points, variable_name_in='value', code_mandatory=True)

    @patch('shybox.processing_points_toolkit.points_to_grid_adapter.interpolate_points2grid_base', return_value=np.ones((2, 2)))
    def test_legacy_wide_station_data_uses_registry_coordinates(self, interpolate):
        values = pd.DataFrame({'Arvier:1000': [-0.7], 'Aymavilles:1020': [5.3]}, index=[self.time])
        codes = pd.DataFrame({'Aymavilles:1020': [0]}, index=[self.time])
        registry = pd.DataFrame({'code': [1000, 1020], 'longitude': [7.1, 7.2], 'latitude': [45.6, 45.7]})

        self.run_process(values, codes, registry=registry, code_mandatory=True)

        for selected, expected in zip(interpolate.call_args.args, ([5.3], [7.2], [45.7])):
            np.testing.assert_array_equal(selected, expected)

    def test_long_and_wide_station_inputs_produce_the_same_elevation_adjusted_grid(self):
        long_data = pd.DataFrame({
            'time': [self.time] * 4,
            'station_id': [1000, 1020, 1040, 1060],
            'longitude': [7.1, 7.2, 7.2, 7.1],
            'latitude': [45.6, 45.7, 45.6, 45.7],
            'altitude': [1000, 1300, 1100, 1200],
            'value': [10, 4, 99, -9998],
        })
        long_data.attrs['units'] = 'degC'
        long_codes = pd.DataFrame({
            'station_id': [1040, 1020, 1000, 1060],
            'flag': [9, 8, 0, 0],
        }, index=[self.time] * 4)
        wide_data = pd.DataFrame({
            'Arvier:1000': [10], 'Aymavilles:1020': [4], 'Bionaz:1040': [99], 'Cogne:1060': [-9998],
        }, index=[self.time])
        wide_data.attrs = long_data.attrs.copy()
        wide_codes = pd.DataFrame({
            'Bionaz:1040': [9], 'Aymavilles:1020': [8], 'Arvier:1000': [0], 'Cogne:1060': [0],
        }, index=[self.time])
        registry = long_data[['station_id', 'longitude', 'latitude', 'altitude']].rename(
            columns={'station_id': 'code', 'altitude': 'height'}
        )

        long_result = self.run_process(
            long_data, long_codes, variable_name_in='value', code_name_in='flag',
            variable_name_out='air_temperature', terrain=self.terrain.transpose(),
        )
        wide_result = self.run_process(
            wide_data, wide_codes, registry=registry, registry_altitude='height', code_mandatory=True,
            variable_name='air_temperature',
        )

        expected = self.terrain.copy(data=np.array([[10., 8.], [6., 4.]]))
        expected.name = 'air_temperature'
        expected.attrs = {
            'units': 'degC',
            'freezing_level_m': 1500.0,
            'snow_level_m': 1400.0,
            'snow_level_temperature': 2.0,
            'regression_type': 'linear',
            'stations_used': 2,
        }
        xr.testing.assert_identical(long_result, expected)
        xr.testing.assert_identical(wide_result, expected)

    def test_missing_station_elevation_is_filled_by_registry_id(self):
        data = self.points.assign(altitude=pd.array([1000, None, 1200, 1000], dtype='Int64'))
        registry = pd.DataFrame({'code': ['1020'], 'altitude': [1300]})

        result = self.run_process(data, variable_name_in='value', registry=registry)

        np.testing.assert_allclose(result.values, [[-0.7, 1.3], [3.3, 5.3]])

    def test_elevation_interpolation_accepts_signed_station_coordinates(self):
        data = self.points.assign(
            longitude=self.points.longitude - 10, latitude=self.points.latitude - 50,
            altitude=[1000, 1300, 1200, 1000],
        )
        terrain = self.terrain.assign_coords(
            longitude=self.terrain.longitude - 10, latitude=self.terrain.latitude - 50,
        )

        result = self.run_process(data, variable_name_in='value', terrain=terrain)

        np.testing.assert_allclose(result.values, [[-0.7, 1.3], [3.3, 5.3]])

    def test_insufficient_elevation_variation_returns_a_nan_grid(self):
        result = self.run_process(self.points.assign(altitude=1000), variable_name_in='value')

        self.assertEqual(result.dims, self.terrain.dims)
        self.assertTrue(np.isnan(result.values).all())

    def test_temperature_process_has_one_discoverable_definition(self):
        self.assertEqual(
            find_process_module('exec_interpolate_points_air_temperature'),
            'shybox.processing_points_toolkit.points_to_grid_adapter',
        )
