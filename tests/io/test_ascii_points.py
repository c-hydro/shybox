"""Tests for selecting columns from point observation files."""

import logging
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import pandas as pd

from shybox.io_toolkit.lib_io_ascii_points import read_points_2d


class TestReadPoints2d(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / 'points.csv'
        self.path.write_text(
            'station_name;value;data;time\nTest station;12.5;99;2026-11-30 10:00\n',
            encoding='utf-8',
        )

    def test_mapping_selects_source_columns_in_order_and_renames_them(self):
        result = read_points_2d(self.path, delimiter=';', columns={'value': 'data', 'station_name': 'station'})

        self.assertEqual(result.columns.tolist(), ['data', 'station'])
        self.assertEqual(result.iloc[0].to_dict(), {'data': 12.5, 'station': 'Test station'})
        self.assertEqual(result.index.tolist(), [pd.Timestamp('2026-11-30 10:00')])

    def test_list_selects_columns_in_order_without_renaming(self):
        result = read_points_2d(self.path, delimiter=';', columns=['value', 'station_name'])

        self.assertEqual(result.columns.tolist(), ['value', 'station_name'])
        self.assertEqual(result.iloc[0].to_dict(), {'value': 12.5, 'station_name': 'Test station'})
        self.assertEqual(result.index.tolist(), [pd.Timestamp('2026-11-30 10:00')])

    def test_mapping_can_rename_the_source_timestamp_to_time(self):
        self.path.write_text('timestamp;value\n2026-11-30 10:00;12.5\n', encoding='utf-8')
        result = read_points_2d(self.path, delimiter=';', columns={'timestamp': 'time', 'value': 'data'})

        self.assertEqual(result.columns.tolist(), ['data'])
        self.assertEqual(result.index.tolist(), [pd.Timestamp('2026-11-30 10:00')])

    def test_missing_columns_are_skipped_and_changes_are_logged(self):
        logger = logging.getLogger('test.points.columns')
        with (
            patch('shybox.logging_toolkit.lib_logging_utils._get_default_log', return_value=logger),
            self.assertLogs(logger, level='INFO') as logged,
        ):
            result = read_points_2d(self.path, delimiter=';', columns={'value': 'temperature', 'quality': 'flag'})
            selected = read_points_2d(self.path, delimiter=';', columns=['station_name', 'quality'])

        self.assertEqual(result.columns.tolist(), ['temperature'])
        self.assertEqual(selected.columns.tolist(), ['station_name'])
        self.assertTrue(any(message.startswith('WARNING:') and "['quality']" in message for message in logged.output))
        self.assertTrue(any('Removed columns' in message and "['station_name', 'data']" in message
                            for message in logged.output))
        self.assertTrue(any('Renamed columns' in message and "{'value': 'temperature'}" in message
                            for message in logged.output))

    def test_integer_mapping_still_renames_headerless_columns_by_position(self):
        rain = self.path.with_name('rain_202611301000.txt')
        rain.write_text('7.5 45.5 1.25\n', encoding='utf-8')
        result = read_points_2d(rain, header=False, delimiter=r'\s+', columns={'lon': 0, 'lat': 1, 'value': 2})

        self.assertEqual(result.iloc[0].to_dict(), {'lon': 7.5, 'lat': 45.5, 'value': 1.25})
        self.assertEqual(result.index.tolist(), [pd.Timestamp('2026-11-30 10:00')])
