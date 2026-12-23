"""Rain station selection and GRISO grid integration."""

import importlib.util
import unittest
from pathlib import Path
from unittest.mock import patch

import numpy as np
import pandas as pd
import xarray as xr

from shybox.processing_points_toolkit.points_to_grid_adapter import exec_interpolate_points_rain


HAS_PRISM = (Path(__file__).resolve().parents[2] / 'shybox/external_toolkit/prism/src/prism').is_dir() or (
    importlib.util.find_spec('prism') is not None)


class TestRainPoints(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch('shybox.logging_toolkit.lib_logging_utils._get_default_log'))
        self.time = pd.Timestamp('2026-11-29 13:00')
        self.terrain = xr.DataArray(
            np.ones((3, 3)), dims=('latitude', 'longitude'),
            coords={'latitude': [45.7, 45.6, 45.5], 'longitude': [7.0, 7.1, 7.2]})

    def run_process(self, data, code=None, **kwargs):
        return exec_interpolate_points_rain(
            {'data': data, 'code': code},
            variable_in={'datasets': {'mapping': {'data': 'data'}}},
            variable_out={'results': {'mapping': {'data': 'rain'}}},
            debug_results=False, **kwargs)

    @unittest.skipUnless(HAS_PRISM, 'PRISM integration requires the external toolkit')
    def test_wide_hour_with_registry_and_quality_codes(self):
        data = pd.DataFrame({'rain:10': [5., 99.], 'rain:20': [23., 99.]},
                            index=pd.date_range(self.time, periods=2, freq='h'))
        code = pd.DataFrame({'code:10': [0], 'code:20': [9]}, index=[self.time])
        registry = pd.DataFrame({'code': [20, 10], 'longitude': [7., 7.1], 'latitude': [45.5, 45.6]})
        result = self.run_process(data, code, registry=registry, time=self.time, ref=self.terrain,
                                  variable_name_out='rain', code_mandatory=True)['rain']
        self.assertEqual(result.name, 'rain')
        self.assertEqual(result.dims, self.terrain.dims)
        self.assertEqual(result.attrs['n_stations'], 1)
        self.assertAlmostEqual(result.values[1, 1], 5.)

    @unittest.skipUnless(HAS_PRISM, 'PRISM integration requires the external toolkit')
    def test_preselected_griso_points(self):
        data = pd.DataFrame({'lon': [7.1], 'lat': [45.6], 'value': [0.]})
        grid = self.terrain.rename({'longitude': 'lon', 'latitude': 'lat'})
        result = self.run_process(data, ref=grid)['rain']
        self.assertEqual(result.dims, grid.dims)
        np.testing.assert_array_equal(result.values, 0.)

    def test_missing_hour_is_mandatory_by_default(self):
        with self.assertRaisesRegex(RuntimeError, 'no .* observations'):
            self.run_process(pd.DataFrame(), time=self.time, ref=self.terrain)
