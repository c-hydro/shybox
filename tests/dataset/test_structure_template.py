"""Regression tests for CRS metadata in dataset structure templates."""
from types import SimpleNamespace
import unittest

import numpy as np
import xarray as xr
from rasterio.crs import CRS

from shybox.dataset_toolkit.dataset_handler_base import Dataset
from shybox.default.lib_default_geo import crs_wkt as default_crs_wkt


class TestStructureTemplate(unittest.TestCase):
    def template_crs(self, array):
        handler = SimpleNamespace(_structure_template={}, _safe_dim=Dataset._safe_dim)
        Dataset.set_structure_template(handler, array)
        return handler._structure_template['data']['crs']

    def test_integer_epsg_and_crs_objects(self):
        array = xr.DataArray([[1]], dims=('y', 'x'))
        expected = CRS.from_epsg(32632)
        for crs in (32632, np.int32(32632), 'EPSG:32632', expected):
            with self.subTest(crs=crs):
                template = array.assign_attrs(crs=crs)
                self.assertEqual(CRS.from_wkt(self.template_crs(template)), expected)
        dataset = array.to_dataset(name='data').assign_coords(crs=32632)
        self.assertEqual(CRS.from_wkt(self.template_crs(dataset)), expected)

    def test_grid_mapping_and_default(self):
        array = xr.DataArray([[1]], dims=('y', 'x'))
        self.assertEqual(self.template_crs(array), default_crs_wkt)
        wkt = CRS.from_epsg(3857).to_wkt()
        for name in ('spatial_ref', 'crs'):
            template = array.assign_coords({name: xr.DataArray(0, attrs={'crs_wkt': wkt})})
            self.assertEqual(self.template_crs(template), wkt)
