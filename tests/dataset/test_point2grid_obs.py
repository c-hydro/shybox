"""Check hourly station converters against the local VDA example data."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from importlib.util import find_spec

import numpy as np


ROOT = Path(__file__).resolve().parents[2]
CASE = ROOT / 'dset/case_study_vda/converter_hmc'
DEM = CASE / 'geo/land/vda.dem.txt'
PRISM = ROOT / 'shybox/external_toolkit/prism/src'


@unittest.skipUnless(DEM.is_file() and find_spec('rasterio') and find_spec('pyresample'),
                     'Requires VDA data and the SHYBOX geo environment')
class TestHourlyStationConverters(unittest.TestCase):
    def convert(self, app, variable, pattern, bounds, report=True):
        import rasterio

        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        root = Path(folder.name)
        base = ROOT / 'workflow/dataset/convert/obs' / f'app_converter_workflow_obs_point2grid_{app}'
        settings = str(base) + ('_vda.json' if app in ('airt', 'rain') else '.json')
        env = dict(os.environ, PYTHONPATH=os.pathsep.join(map(str, (ROOT, PRISM))), DOMAIN_NAME='vda',
                   MPLBACKEND='Agg', PATH_APP=str(ROOT), PATH_GEO=str(CASE / 'geo'),
                   PATH_SRC=str(CASE / 'data/weather_stations'), PATH_DST=str(root / 'maps'),
                   PATH_LOG=str(root / 'log'), PATH_TMP=str(root / 'tmp'),
                   TIME_RUN='2026-11-29 13:00', TIME_START='2026-11-29 12:00',
                   TIME_END='2026-11-29 13:00', TIME_PERIOD='2')
        if report:
            env['PATH_MONITORING_REPORT'] = str(root / 'reports')
        else:
            env.pop('PATH_REPORT', None)
            env.pop('PATH_MONITORING_REPORT', None)
        result = subprocess.run([sys.executable, '-B', str(base) + '_main.py', '-settings_file', settings],
                                env=env, cwd=root, capture_output=True, text=True, timeout=90)
        self.assertEqual(result.returncode, 0, (result.stdout + result.stderr)[-2000:])
        files = [root / 'maps/2026/11/29' / pattern.format(hour) for hour in (12, 13)]
        if report:
            record = json.loads((root / 'reports/vda' / variable / f'report_obs2map_{variable}_202611291300.json').read_text())
            self.assertEqual(record['variables']['path_monitoring_report'], str(root / 'reports'))
            self.assertNotIn('path_report', record['variables'])
            self.assertEqual(record['execution'], 'done')
            self.assertEqual(len(record['input_files']), 3)
            self.assertEqual(record['output_files'], list(map(str, files)))
        else:
            self.assertFalse((root / '{path_report}').exists())
            self.assertFalse((root / '{path_monitoring_report}').exists())

        # Compare the original GRISO output with and without report handling.
        if app == 'rain' and report:
            unmonitored = self.convert(app, variable, pattern, bounds, report=False)
            for path, reference in zip(files, unmonitored):
                with rasterio.open(path) as output, rasterio.open(reference) as baseline:
                    self.assertEqual(output.profile, baseline.profile)
                    np.testing.assert_array_equal(output.read(), baseline.read())

        with rasterio.open(DEM) as terrain:
            valid = terrain.read(1) != terrain.nodata
            for path in files:
                with rasterio.open(path) as output:
                    self.assertTrue(output.transform.almost_equals(terrain.transform))
                    self.assertEqual(output.crs.to_epsg(), 4326)
                    grid = output.read(1)
                    if app != 'rain':
                        self.assertEqual(output.nodata, -9999)
                        self.assertTrue(np.all(grid[~valid] == output.nodata))
                    values = grid[valid]
                    self.assertTrue(np.isfinite(values).all())
                    self.assertGreaterEqual(values.min(), bounds[0])
                    self.assertLessEqual(values.max(), bounds[1])
                    self.assertGreater(np.ptp(values), 0)

        return files

    def test_humidity_and_radiation_launchers(self):
        for variable in ('relative_humidity', 'incoming_radiation'):
            with self.subTest(variable=variable):
                self.check_launcher(variable, variable, f'map_{variable}_202611291300.tiff')

    def test_air_temperature_launcher(self):
        self.check_launcher('air_temperature', 'airt_vda', 'map_air_temperature_202611291300.tiff')

    @unittest.skipUnless((PRISM / 'prism').is_dir() or find_spec('prism'), 'Requires PRISM GRISO')
    def test_rain_launcher(self):
        self.check_launcher('rain', 'rain_vda', 'rain_by_griso_202611291300.tif')

    def check_launcher(self, variable, settings_name, map_name):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            (root / 'library').mkdir()
            (root / 'library/package_shybox').symlink_to(ROOT)
            obs = ROOT / 'workflow/dataset/convert/obs'
            launcher = obs / f'exec_converter_workflow_obs_point2grid_{variable}.sh'
            settings = obs / f'app_converter_workflow_obs_point2grid_{settings_name}.json'
            env = dict(PATH=os.environ['PATH'], ROOT_MAIN=folder, SHYBOX_PYTHON=sys.executable,
                       PATH_GEO=str(CASE / 'geo'), PATH_SRC=str(CASE / 'data/weather_stations'),
                       PATH_DST=str(root / 'maps'), PATH_MONITORING_REPORT=str(root / 'reports'),
                       PROJ_DATA=str(Path(sys.prefix) / 'share/proj'), MPLBACKEND='Agg')
            def launch(*args):
                result = subprocess.run([launcher, *args], env=env, cwd=root, capture_output=True,
                                        text=True, timeout=90)
                self.assertEqual(result.returncode, 0, (result.stdout + result.stderr)[-1800:])
                return result.stdout
            preview = launch('--dry-run', 'realtime', '0')
            self.assertIn(f'app_converter_workflow_obs_point2grid_{variable}_realtime.json', preview)
            self.assertFalse((root / 'envs').exists())
            args = ('--settings-file', settings, 'history', '2026-11-29 13:00', '2026-11-29 13:00')
            filename = f'env_history_{variable}_20261129_13.env'
            source = root / 'envs/downloader/ground_network/2026/11/29' / filename
            source.parent.mkdir(parents=True)
            source.write_text('STATUS=success\n')
            env['SHYBOX_ENV_MANDATORY_SRC'] = 'true'
            output = launch(*args)
            self.assertIn(f' ::: PRINT ENV SRC FILE: {source}', output)
            dst = root / 'envs/converter/ground_network/2026/11/29' / filename
            self.assertIn(f' ::: PRINT ENV DST FILE: {dst}', output)
            self.assertIn('SOURCE_STATUS=success', dst.read_text().splitlines())
            report = root / 'reports/vda' / variable / f'report_obs2map_{variable}_202611291300.json'
            record = json.loads(report.read_text())
            self.assertEqual(record['execution'], 'done')
            self.assertTrue((root / 'maps/2026/11/29' / map_name).is_file())
            self.assertIn('SKIP CONVERSION', launch(*args))
            env['SHYBOX_ENV_PRINT'] = 'false'
            self.assertNotIn('PRINT ENV', launch('--force', *args))
            self.assertNotEqual(json.loads(report.read_text())['execution_id'], record['execution_id'])
    def test_relative_humidity(self):
        self.convert('relative_humidity', 'relative_humidity', 'map_relative_humidity_20261129{}00.tiff', (0, 100))

    def test_incoming_radiation(self):
        self.convert('incoming_radiation', 'incoming_radiation', 'map_incoming_radiation_20261129{}00.tiff',
                     (0, 1500))

    def test_air_temperature(self):
        self.convert('airt', 'air_temperature', 'map_air_temperature_20261129{}00.tiff', (-60, 50))

    @unittest.skipUnless((PRISM / 'prism').is_dir() or find_spec('prism'), 'Requires PRISM GRISO')
    def test_griso_rain(self):
        self.convert('rain', 'rain', 'rain_by_griso_20261129{}00.tif', (0, 3))

    def test_run_without_report_directory(self):
        self.convert('incoming_radiation', 'incoming_radiation', 'map_incoming_radiation_20261129{}00.tiff',
                     (0, 1500), report=False)


SNOW = ROOT / 'dset/case_study_vda/converter_s3m_hs'


@unittest.skipUnless((SNOW / 'data/s3m/2026/01/01/SnowHeight_202601011100.tif').is_file()
                     and find_spec('rasterio') and find_spec('pyresample'), 'Requires VDA snow data and geo libraries')
class TestSnowHeightReport(unittest.TestCase):
    def test_report_preserves_snow_height_netcdf(self):
        import xarray as xr

        app = ROOT / 'workflow/dataset/convert/obs/app_converter_workflow_obs_point2grid_hs'
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            env = dict(os.environ, PYTHONPATH=str(ROOT), DOMAIN_NAME='vda', MPLBACKEND='Agg',
                       PATH_APP=str(ROOT), PATH_GEO=str(SNOW / 'geo'), PATH_SRC=str(SNOW / 'data'),
                       PATH_REPORT=str(root / 'reports'), PATH_DST=str(root / 'maps'),
                       PATH_LOG=str(root / 'log'), PATH_TMP=str(root / 'tmp'),
                       TIME_RUN='2026-01-01 11:00', TIME_START='2026-01-01 11:00',
                       TIME_END='2026-01-01 11:00', TIME_PERIOD='1')
            result = subprocess.run(
                [sys.executable, '-B', str(app) + '_main.py', '-settings_file', str(app) + '_vda.json'],
                cwd=root, env=env, capture_output=True, text=True, timeout=180)
            self.assertEqual(result.returncode, 0, (result.stdout + result.stderr)[-2000:])
            path = root / 'reports/vda/snow_height/report_obs2map_snow_height_202601011100.json'
            record = json.loads(path.read_text())
            self.assertEqual(record['variables']['path_report'], str(root / 'reports'))
            self.assertNotIn('path_monitoring_report', record['variables'])
            self.assertEqual(record['execution'], 'done')
            self.assertEqual(len(record['input_files']), 9)
            output = root / 'maps/2026/01/01/snow_data_202601011100.nc'
            self.assertEqual(record['output_files'], [str(output)])
            # The original snow converter uses the uppercase NetCDF variable name.
            env.pop('PATH_REPORT')
            env.update(PATH_DST=str(root / 'baseline'), PATH_TMP=str(root / 'baseline_tmp'))
            baseline = subprocess.run(result.args, cwd=root, env=env, capture_output=True, text=True, timeout=180)
            self.assertEqual(baseline.returncode, 0, (baseline.stdout + baseline.stderr)[-2000:])
            with xr.open_dataset(output) as data, xr.open_dataset(root / 'baseline/2026/01/01' / output.name) as expected:
                self.assertIn('SNOW_HEIGHT', data.data_vars)
                xr.testing.assert_identical(data, expected)
