"""Tests for the shared interpolation-grid operations."""

import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import numpy as np
import rasterio
import xarray as xr
from rasterio.transform import Affine

from shybox.io_toolkit.tiff_wrapper import write_tiff_grid2d
from shybox.processing_points_toolkit.lib_proc_interpolate_generic import (
    exec_mask_grid, exec_set_null, set_crs, set_transform,
)


class TestGridOperations(unittest.TestCase):
    def setUp(self):
        self.data = xr.DataArray(
            [[1.0, 2.0], [3.0, 4.0]], dims=('latitude', 'longitude'),
            coords={'latitude': [46, 45], 'longitude': [7, 8]}, attrs={'units': 'degC'},
        )
        logger = patch('shybox.logging_toolkit.lib_logging_utils._get_default_log')
        logger.start()
        self.addCleanup(logger.stop)

    def run_process(self, process, data, **kwargs):
        return process(
            {'data_raw': data}, variable_in={'datasets': {'mapping': {'data_raw': 'input'}}},
            variable_out={'results': {'mapping': {'output': 'grid'}}}, **kwargs,
        )['grid']

    def test_mask_respects_reference_nodata_and_keeps_valid_zero(self):
        reference = self.data.copy(data=[[0, -32768], [np.nan, 30]]).assign_attrs(nodata=-32768)

        result = self.run_process(exec_mask_grid, self.data, terrain=reference, fill_value=-9999)

        np.testing.assert_array_equal(result.values, [[1, -9999], [-9999, 4]])
        self.assertEqual(result.attrs, self.data.attrs)

    def test_mask_handles_boolean_references_and_rejects_mismatched_coordinates(self):
        reference = self.data.copy(data=[[True, False], [True, False]])
        result = self.run_process(exec_mask_grid, self.data, ref={'terrain': reference})
        np.testing.assert_array_equal(result.values, [[1, np.nan], [3, np.nan]])

        with self.assertRaises(ValueError):
            self.run_process(exec_mask_grid, self.data, ref=reference.assign_coords(longitude=[7.5, 8.5]))

    def test_nodata_is_used_in_values_and_geotiff_metadata(self):
        data = self.data.copy(data=[[1, np.nan], [-32768, np.inf]]).assign_attrs(nodata=-32768)

        result = self.run_process(exec_set_null, data, no_data_value=-32768, fill_value=-1)
        result = set_transform(set_crs(result))

        np.testing.assert_array_equal(result.values, [[1, -1], [-1, -1]])
        self.assertEqual(result.attrs['nodata'], -1)
        self.assertEqual(result.attrs['units'], 'degC')
        self.assertEqual(result.attrs['transform'], Affine(1, 0, 6.5, 0, -1, 46.5))
        self.assertEqual(result.attrs['crs'].to_epsg(), 4326)
        self.assertNotIn('transform', data.attrs)
        with tempfile.TemporaryDirectory() as directory:
            target = Path(directory) / 'grid.tif'
            write_tiff_grid2d(result, file_path=target)
            with rasterio.open(target) as raster:
                self.assertEqual(raster.nodata, -1)
                np.testing.assert_array_equal(raster.read(1), result.values)

    def test_georeferencing_helpers_accept_explicit_metadata(self):
        transform = Affine(10, 0, 450000, 0, -10, 5100000)
        result = set_transform(self.data, transform=transform)
        result = set_crs(result, crs='EPSG:32632')

        self.assertEqual(result.attrs['transform'], transform)
        self.assertEqual(result.attrs['crs'].to_epsg(), 32632)
        np.testing.assert_array_equal(result.values, self.data.values)
