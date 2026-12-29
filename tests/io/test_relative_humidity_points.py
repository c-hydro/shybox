"""Tests for filtering observed relative humidity."""

import unittest
from unittest.mock import patch

import numpy as np
import pandas as pd
import xarray as xr

from shybox.processing_points_toolkit.lib_proc_interpolate_relative_humidity import (
    filter_relative_humidity, interpolate_points_relative_humidity,
)
from shybox.processing_points_toolkit.points_to_grid_adapter import exec_interpolate_points_relative_humidity


class TestRelativeHumidityPoints(unittest.TestCase):
    def test_filter_keeps_valid_percentages_and_station_metadata(self):
        values = ['0', '52.5', 100, -9999, -9998, None, float('nan'), float('inf'), -1, 101, 'bad']
        time = pd.DatetimeIndex(['2026-11-29 13:00'] * len(values), name='time')
        data = pd.DataFrame({'value': values, 'station_id': range(len(values))}, index=time)

        filtered = filter_relative_humidity(data)

        self.assertEqual(filtered['value'].tolist(), [0.0, 52.5, 100.0])
        self.assertEqual(filtered['station_id'].tolist(), [0, 1, 2])
        self.assertTrue(filtered.index.equals(time[:3]))
        self.assertEqual(data['value'].iloc[0], '0')

    def test_filter_accepts_a_renamed_column_and_custom_missing_value(self):
        data = pd.DataFrame({'data': [0, 42, 100], 'longitude': [7, 8, 9]})

        filtered = filter_relative_humidity(data, value_column='data', no_data_value=42)

        self.assertEqual(filtered.to_dict('list'), {'data': [0, 100], 'longitude': [7, 9]})

    def test_idw_uses_valid_observations_and_applies_the_terrain_mask(self):
        terrain = xr.DataArray(
            [[800, np.nan], [900, 950]], dims=('latitude', 'longitude'),
            coords={'latitude': [45.6, 45.5], 'longitude': [7.0, 7.1]}, attrs={'crs': 'EPSG:4326'},
        )
        points = pd.DataFrame({'value': [50, -9999, 101], 'longitude': [7, 7, 7.1], 'latitude': [45.6, 45.6, 45.5]})

        result = interpolate_points_relative_humidity(points, terrain, neighbours=1, fill_value=-32768)

        self.assertIsInstance(result, np.ndarray)
        np.testing.assert_allclose(result, 50)
        with patch('shybox.logging_toolkit.lib_logging_utils._get_default_log'):
            result = exec_interpolate_points_relative_humidity(
                {'data': points}, terrain=terrain, neighbours=1, fill_value=-32768,
                variable_in={'datasets': {'mapping': {'data': 'observations'}}},
                variable_out={'results': {'mapping': {'data': 'relative_humidity'}}},
            )['relative_humidity']
        np.testing.assert_allclose(result.values, [[50, -32768], [50, 50]])
        self.assertEqual(result.name, 'relative_humidity')
        self.assertEqual(result.attrs, {'units': '%', 'crs': 'EPSG:4326', 'nodata': -32768})

    def test_workflow_process_selects_only_the_requested_hour(self):
        hour = pd.Timestamp('2026-11-29 13:00')
        terrain = xr.DataArray(
            [[800, 850], [900, 950]], dims=('latitude', 'longitude'),
            coords={'latitude': [45.6, 45.5], 'longitude': [7.0, 7.1]},
        )
        points = pd.DataFrame(
            {'value': [50, 90], 'longitude': [7, 7], 'latitude': [45.6, 45.6]},
            index=pd.DatetimeIndex([hour, pd.Timestamp('2026-11-29 14:00')], name='time'),
        )

        with patch('shybox.logging_toolkit.lib_logging_utils._get_default_log'):
            result = exec_interpolate_points_relative_humidity(
                {'data': points}, terrain=terrain, time=hour, neighbours=1,
                variable_in={'datasets': {'mapping': {'data': 'observations'}}},
                variable_out={'results': {'mapping': {'data': 'relative_humidity'}}},
            )['relative_humidity']

        np.testing.assert_allclose(result.values, 50)
