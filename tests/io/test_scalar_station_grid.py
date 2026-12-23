"""Tests for gridding observed wind speed and incoming radiation."""

import unittest
from unittest.mock import patch

import numpy as np
import pandas as pd
import xarray as xr

from shybox.processing_points_toolkit.lib_proc_interpolate_incoming_radiation import (
    interpolate_points_incoming_radiation,
)
from shybox.processing_points_toolkit.lib_proc_interpolate_wind_speed import interpolate_points_wind_speed
from shybox.processing_points_toolkit.points_to_grid_adapter import (
    exec_interpolate_points_incoming_radiation,
    exec_interpolate_points_wind_speed,
)


class TestScalarStationGrid(unittest.TestCase):
    def test_methods_keep_zero_and_skip_missing_and_negative_measurements(self):
        terrain = xr.DataArray(
            [[800, 900], [np.nan, 950]], dims=('latitude', 'longitude'),
            coords={'latitude': [45.6, 45.5], 'longitude': [7.0, 7.1]}, attrs={'crs': 'EPSG:4326'},
        )
        cases = (
            (interpolate_points_wind_speed, 'wind_speed', 'm/s', 4),
            (interpolate_points_incoming_radiation, 'incoming_radiation', 'W/m²', 350),
        )
        for interpolate, name, unit, reading in cases:
            with self.subTest(variable=name):
                points = pd.DataFrame({
                    'value': [0, reading, -9999, -1, np.inf],
                    'longitude': [7.0, 7.1, 7.0, 7.1, 7.1],
                    'latitude': [45.6, 45.6, 45.6, 45.5, 45.5],
                })
                result = interpolate(points, terrain, neighbours=1)

                np.testing.assert_allclose(result.values, [[0, reading], [-9999, reading]])
                self.assertEqual(result.name, name)
                self.assertEqual(result.attrs, {'crs': 'EPSG:4326', 'units': unit, 'nodata': -9999})

    def test_workflow_processes_use_the_configured_value_column_and_hour(self):
        hour = pd.Timestamp('2026-11-29 13:00')
        terrain = xr.DataArray(
            [[800, 850], [900, 950]], dims=('latitude', 'longitude'),
            coords={'latitude': [45.6, 45.5], 'longitude': [7.0, 7.1]},
        )
        points = pd.DataFrame(
            {'data': [4, 9], 'longitude': [7, 7], 'latitude': [45.6, 45.6]},
            index=pd.DatetimeIndex([hour, hour + pd.Timedelta(hours=1)], name='time'),
        )
        cases = (
            (exec_interpolate_points_wind_speed, 'wind_speed'),
            (exec_interpolate_points_incoming_radiation, 'incoming_radiation'),
        )
        for process, name in cases:
            with self.subTest(variable=name), patch('shybox.logging_toolkit.lib_logging_utils._get_default_log'):
                result = process(
                    {'data': points}, terrain=terrain, time=hour, neighbours=1, value_column='data',
                    variable_in={'datasets': {'mapping': {'data': 'observations'}}},
                    variable_out={'results': {'mapping': {'data': name}}},
                )[name]

                np.testing.assert_allclose(result.values, 4)
