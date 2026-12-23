"""Tests for georeferencing TIFF rasters from xarray coordinates."""

import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import numpy as np
import rasterio
import xarray as xr
from rasterio.transform import Affine

from shybox.io_toolkit.lib_io_tiff import write_tiff_base
from shybox.io_toolkit.tiff_wrapper import write_tiff_grid2d


class TestWriteTiff(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / 'grid.tiff'
        logger = patch('shybox.logging_toolkit.lib_logging_utils._get_default_log')
        logger.start()
        self.addCleanup(logger.stop)

    def test_grid_writer_uses_pixel_centers_and_preserves_row_order(self):
        values = np.arange(6, dtype=float).reshape(2, 3)
        for latitudes, dy, origin_y in (([46.0, 45.5], -0.5, 46.25), ([45.5, 46.0], 0.5, 45.25)):
            with self.subTest(latitudes=latitudes):
                data = xr.DataArray(
                    values, dims=('row', 'column'),
                    coords={'longitude': ('column', [7.0, 7.25, 7.5]), 'latitude': ('row', latitudes)},
                    attrs={'crs': 'EPSG:4326'},
                )

                write_tiff_grid2d(data, file_path=self.path, variable_name='air_temperature')

                with rasterio.open(self.path) as raster:
                    self.assertEqual(raster.transform, Affine(0.25, 0, 6.875, 0, dy, origin_y))
                    self.assertEqual(raster.crs.to_epsg(), 4326)
                    np.testing.assert_array_equal(raster.read(1), values)

    def test_data_transform_metadata_is_used_when_axes_have_no_coordinates(self):
        transform = Affine(30, 0, 100, 0, -30, 200)
        data = xr.DataArray(np.ones((2, 2)), dims=('y', 'x'), attrs={'transform': transform, 'crs': 'EPSG:32632'})

        write_tiff_base(self.path, data)

        with rasterio.open(self.path) as raster:
            self.assertEqual(raster.transform, transform)

    def test_irregular_coordinates_require_an_explicit_transform(self):
        data = xr.DataArray(
            np.ones((2, 3)), dims=('y', 'x'), coords={'x': [1, 2, 4], 'y': [2, 1]},
            attrs={'crs': 'EPSG:4326'},
        )

        with self.assertRaisesRegex(ValueError, 'regular spatial coordinates'):
            write_tiff_base(self.path, data)

    def test_geographic_coordinates_use_wgs84_without_crs_metadata(self):
        data = xr.DataArray(
            np.ones((2, 2)), dims=('latitude', 'longitude'),
            coords={'longitude': [7.0, 7.25], 'latitude': [46.0, 45.5]},
        )

        write_tiff_grid2d(data, file_path=self.path)

        with rasterio.open(self.path) as raster:
            self.assertEqual(raster.crs.to_epsg(), 4326)

    def test_grid_mapping_coordinate_supplies_projected_crs(self):
        data = xr.DataArray(
            np.ones((2, 2)), dims=('y', 'x'), coords={'x': [450000, 450030], 'y': [5100030, 5100000]},
        ).assign_coords(projection=xr.DataArray(0, attrs={'crs_wkt': rasterio.crs.CRS.from_epsg(32632).to_wkt()}))
        data.encoding['grid_mapping'] = 'projection'

        write_tiff_base(self.path, data)

        with rasterio.open(self.path) as raster:
            self.assertEqual(raster.crs.to_epsg(), 32632)

    def test_unnamed_geographic_axes_do_not_imply_a_crs(self):
        data = xr.DataArray(np.ones((2, 2)), dims=('y', 'x'), coords={'x': [7.0, 7.25], 'y': [46.0, 45.5]})

        with self.assertRaisesRegex(ValueError, 'Raster CRS is not defined'):
            write_tiff_base(self.path, data)
