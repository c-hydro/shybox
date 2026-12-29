"""Tests for gridding observed wind speed and incoming radiation."""

import unittest
from unittest.mock import patch

import numpy as np
import pandas as pd
import xarray as xr

from shybox.processing_points_toolkit.lib_proc_interpolate_incoming_radiation import (
    filter_incoming_radiation, interpolate_points_incoming_radiation,
)
from shybox.processing_points_toolkit.lib_proc_interpolate_wind_speed import filter_wind_speed, interpolate_points_wind_speed
from shybox.processing_points_toolkit.points_to_grid_adapter import (
    exec_interpolate_points_incoming_radiation,
    exec_interpolate_points_wind_speed,
)


class TestScalarStationGrid(unittest.TestCase):
    def test_optional_maximum_and_missing_marker(self):
        points = pd.DataFrame({'data': ['0', '3', '4', '5', 'bad', None, -1]})
        for select in (filter_wind_speed, filter_incoming_radiation):
            with self.subTest(select=select):
                result = select(points, 'data', maximum=4, no_data_value=3)
                self.assertEqual(result['data'].tolist(), [0, 4])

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

                np.testing.assert_allclose(result, [[0, reading], [0, reading]])
                self.assertIsInstance(result, np.ndarray)
                process = (exec_interpolate_points_wind_speed if name == 'wind_speed'
                           else exec_interpolate_points_incoming_radiation)
                with patch('shybox.logging_toolkit.lib_logging_utils._get_default_log'):
                    result = process(
                        {'data': points}, terrain=terrain, debug_data=False, debug_results=False, neighbours=1,
                        variable_in={'datasets': {'mapping': {'data': 'observations'}}},
                        variable_out={'results': {'mapping': {'data': name}}},
                    )[name]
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
                    {'data': points}, terrain=terrain, debug_data=False, debug_results=False, time=hour, neighbours=1, value_column='data',
                    variable_in={'datasets': {'mapping': {'data': 'observations'}}},
                    variable_out={'results': {'mapping': {'data': name}}},
                )[name]

                self.assertIsInstance(result, xr.DataArray)
                self.assertEqual(result.dims, terrain.dims)
                xr.testing.assert_identical(result.coords.to_dataset(), terrain.coords.to_dataset())
                np.testing.assert_allclose(result.values, 4)

    def test_station_debug_views(self):
        import matplotlib.pyplot as plt
        from shybox.generic_toolkit.lib_utils_debug import plot_points

        data = pd.DataFrame({'station_id': ['A', 'B', 'C'], 'x': [7, 8, 'bad'], 'y': [45, 46, 47],
                             'reading': ['0', -9999, 3]})
        for view in ('table', 'map', 'both'):
            with self.subTest(view=view), patch.object(plt, 'show'), patch.object(plt, 'pause'):
                fig = plot_points(data, longitude_column='x', latitude_column='y', value_column='reading', view=view)
                self.addCleanup(plt.close, fig)
                fig.canvas.draw()
                if view != 'map':
                    table = fig.axes[0].tables[0]
                    self.assertEqual(table[2, 3].get_text().get_text(), '-9999')
                if view != 'table':
                    axis = fig.axes[int(view == 'both')]
                    np.testing.assert_array_equal(axis.collections[0].get_offsets(), [[7, 45]])
                    self.assertEqual(axis.texts[0].get_text(), '0')

    def test_debug_views_preserve_the_output_grid(self):
        from shybox.processing_points_toolkit import points_to_grid_adapter as adapter

        terrain = xr.DataArray([[1, np.nan], [1, 1]], dims=('latitude', 'longitude'),
                               coords={'latitude': [46, 45], 'longitude': [7, 8]})
        data = pd.DataFrame({'x': [7], 'y': [46], 'value': [3]})
        for name in ('relative_humidity', 'wind_speed', 'incoming_radiation'):
            process = getattr(adapter, 'exec_interpolate_points_' + name)
            options = dict(terrain=terrain, longitude_column='x', latitude_column='y', neighbours=1,
                           variable_in={'datasets': {'mapping': {'data': 'observations'}}},
                           variable_out={'results': {'mapping': {'data': name}}})
            with self.subTest(name=name), patch.object(adapter, 'plot_points') as stations, \
                    patch.object(adapter, 'plot_data') as grid, patch('shybox.logging_toolkit.lib_logging_utils._get_default_log'):
                expected = process({'data': data}, debug_data=False, debug_results=False, **options)[name]
                stations.assert_not_called()
                grid.assert_not_called()
                result = process({'data': data}, debug_data='map', debug_results=True, flag_background=True, flag_station=True, **options)[name]
                xr.testing.assert_identical(result, expected)
                self.assertTrue(stations.call_args.kwargs['flag_background'])
                self.assertTrue(stations.call_args.kwargs['flag_station'])
                self.assertEqual(stations.call_args.kwargs['view'], 'map')
                self.assertEqual(stations.call_args.kwargs['longitude_column'], 'x')
                self.assertTrue(np.isnan(grid.call_args.args[0].values[0, 1]))

    def test_station_background_is_optional_and_falls_back_offline(self):
        import matplotlib.pyplot as plt
        from shybox.generic_toolkit import lib_utils_debug as debug

        data = pd.DataFrame({'longitude': [7.0], 'latitude': [45.0], 'value': [3]})
        with patch.object(debug, '_osm_tile', return_value=np.ones((8, 8, 3))) as tile, \
                patch.object(plt, 'show'), patch.object(plt, 'pause'):
            self.addCleanup(plt.close, debug.plot_points(data, view='map'))
            self.addCleanup(plt.close, debug.plot_points(data, view='table', flag_background=True))
            tile.assert_not_called()
            fig = debug.plot_points(data, view='map', flag_background=True)
            self.addCleanup(plt.close, fig)
            fig.canvas.draw()
            ax = fig.axes[0]
            self.assertTrue(0 < len(ax.images) <= 9)
            self.assertTrue(any('OpenStreetMap' in t.get_text() for t in ax.texts))
            np.testing.assert_allclose(ax.collections[0].get_offsets(), [[7, 50.4989867]])
            tile.side_effect = OSError('offline')
            with self.assertLogs(debug.__name__, level='WARNING'):
                fallback = debug.plot_points(data, view='map', flag_background=True)
            self.addCleanup(plt.close, fallback)
            np.testing.assert_allclose(fallback.axes[0].collections[0].get_offsets(), [[7, 45]])

    def test_station_labels_follow_filtered_points(self):
        import matplotlib.pyplot as plt
        from shybox.generic_toolkit.lib_utils_debug import plot_points

        data = pd.DataFrame({'longitude': [7, 8, 9], 'latitude': [45, 46, 47],
                             'station_id': ['A', 'B', None], 'value': [-9999, 0, 3]})
        with patch.object(plt, 'show'), patch.object(plt, 'pause'):
            fig = plot_points(data, view='map', flag_station=True)
            self.addCleanup(plt.close, fig)
            self.assertEqual([text.get_text() for text in fig.axes[0].texts], ['B  0', '3'])
