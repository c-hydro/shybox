"""Run the wind speed converter with isolated report and map directories."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from importlib.util import find_spec


ROOT = Path(__file__).resolve().parents[2]
APP = ROOT / 'workflow/dataset/convert/obs/app_converter_workflow_obs_point2grid_wind_speed'
CASE = ROOT / 'dset/case_study_vda/converter_hmc'


@unittest.skipUnless(find_spec('rasterio') and find_spec('pyresample'), 'Requires SHYBOX geo libraries')
class TestWindSpeedReport(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.env = dict(os.environ, PYTHONPATH=str(ROOT), DOMAIN_NAME='vda',
                        PROJ_DATA=str(Path(sys.prefix) / 'share/proj'),
                        TIME_RUN='2026-11-29 06:00', TIME_START='2026-11-29 05:00',
                        TIME_END='2026-11-29 06:00', TIME_PERIOD='2',
                        PATH_GEO=str(CASE / 'geo'), PATH_SRC=str(CASE / 'data/weather_stations'),
                        PATH_REPORT=str(self.root / 'reports'),
                        PATH_DST=str(self.root / 'maps'), PATH_LOG=str(self.root / 'log'),
                        PATH_TMP=str(self.root / 'tmp'), PATH_APP=str(ROOT))

    def convert(self, *args, status=0, stamp='202611290600'):
        result = subprocess.run(
            [sys.executable, '-B', str(APP) + '_main.py', '-settings_file', str(APP) + '.json', *args],
            cwd=self.root, env=self.env, capture_output=True, text=True, timeout=90)
        self.assertEqual(result.returncode, status, (result.stdout + result.stderr)[-1800:])
        path, = (self.root / 'reports/vda/wind_speed').glob('report_*.json')
        self.assertEqual(path.name, f'report_obs2map_wind_speed_{stamp}.json')
        table = result.stdout + result.stderr
        rows = [line for line in table.splitlines() if 'report:file_name' in line]
        self.assertEqual(len(rows), 1)
        self.assertIn(path.name, rows[0])
        return json.loads(path.read_text())

    def test_missing_station_files(self):
        self.env.update(HOME=str(self.root), PATH_REPORT='$HOME/reports',
                        PATH_SRC=str(self.root / 'missing'))
        report = self.convert('-time', '2026-11-29 08:00', status=1, stamp='202611290800')
        self.assertEqual(report['run_time'], '2026-11-29T07:00:00.000000Z')
        self.assertEqual(report['variables']['path_report'], str(self.root / 'reports'))
        self.assertEqual(report['execution'], 'input_not_available')
        self.assertEqual([Path(p).name for p in report['missing_files'] if p.endswith('.csv')],
                         ['weather_stations_wind_speed_202611290500.csv',
                          'weather_stations_wind_speed_202611290600.csv'])

    @unittest.skipUnless((CASE / 'geo/land/vda.dem.txt').is_file(), 'Requires VDA example data')
    def test_convert_and_skip(self):
        report = self.convert()
        self.assertEqual(report['execution'], 'done')
        self.assertEqual(report['run_time'], '2026-11-29T05:00:00.000000Z')
        self.assertEqual(report['variables']['domain'], 'vda')
        self.assertEqual(report['variables']['path_report'], self.env['PATH_REPORT'])
        self.assertEqual(report['environment'], {})
        self.assertEqual(len(report['input_files']), 3)
        self.assertEqual(len(report['output_files']), 2)
        self.assertTrue(all(self.root / 'maps' in Path(p).parents for p in report['output_files']))
        self.assertTrue(all(Path(p).is_file() for p in report['output_files']))
        self.assertEqual(self.convert(), report)
        self.assertNotEqual(self.convert('-f')['execution_id'], report['execution_id'])
