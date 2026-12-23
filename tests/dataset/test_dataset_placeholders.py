import unittest
from unittest.mock import Mock, patch

import pandas as pd

from shybox.dataset_toolkit.dataset_handler_base import Dataset


class TestDatasetPlaceholders(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch("shybox.dataset_toolkit.dataset_handler_base.log_data"))
        self.dataset = Mock(variable_template={}, file_format='csv', memory_active=False)
        self.dataset.get_key = Dataset.get_key.__get__(self.dataset)
        self.dataset.get_time_signature.side_effect = lambda time: time
        self.dataset.get_placeholders = Dataset.get_placeholders.__get__(self.dataset)
        self.dataset.loc_pattern = '/inputs/{domain}/rain_{member}_%Y%m%d.csv'
        self.time = pd.Timestamp('2026-12-23')

    def test_incomplete_location_stops_before_cache_or_file_access(self):
        with self.assertRaisesRegex(ValueError, r'rain_{member}_20261223.csv.*domain, member'):
            Dataset.get_data(self.dataset, time=self.time, memory_active=True)
        self.assertFalse(self.dataset.memory_active)
        self.dataset._check_data.assert_not_called()
        self.dataset._read_data.assert_not_called()

    def test_complete_location_reaches_reader(self):
        Dataset.get_data(self.dataset, time=self.time, domain='vda', member='001', as_is=True)
        self.dataset._read_data.assert_called_once_with(
            '/inputs/vda/rain_001_20261223.csv', domain='vda', member='001')
