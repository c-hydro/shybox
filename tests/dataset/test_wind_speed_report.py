"""Run the wind speed converter with isolated report and map directories."""
import json
import os
import shlex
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

    @unittest.skipUnless((CASE / 'geo/land/vda.dem.txt').is_file(), 'Requires VDA example data')
    def test_launcher_with_relocated_root(self):
        library = self.root / 'library'
        library.mkdir()
        (library / 'package_shybox').symlink_to(ROOT)
        launcher = APP.with_name('exec_converter_workflow_obs_point2grid_wind_speed.sh')
        env = dict(self.env, ROOT_MAIN=str(self.root), SHYBOX_PYTHON=sys.executable,
                   SHYBOX_ENV_MANDATORY_SRC='true', SHYBOX_ENV_MANDATORY_DST='false')
        for key in ('TIME_START', 'TIME_END', 'TIME_RUN', 'TIME_PERIOD', 'PATH_APP',
                    'SHYBOX_ENV_PRINT', 'SHYBOX_OBS_SETTINGS_FOLDER', 'SHYBOX_OBS_SETTINGS_FILE', 'SHYBOX_LOCK_DIR', 'SHYBOX_REPORT_DIR', 'SHYBOX_RUN_VARIABLE'):
            env.pop(key, None)
        env['SHYBOX_OBS_SETTINGS_FILE'] = str(APP.with_suffix('.json'))
        source = self.root / 'envs/downloader/ground_network/2026/11/29/env_history_wind_speed_20261129_06.env'
        source.parent.mkdir(parents=True)
        source.write_text('STATUS=success\nPRIVATE_VALUE=hidden-value\ntouch unexpected\n')
        result = subprocess.run(
            [launcher, 'history', '2026-11-29 05:00', '2026-11-29 06:00'],
            cwd=self.root, env=env, capture_output=True, text=True, timeout=90)
        self.assertEqual(result.returncode, 0, (result.stdout + result.stderr)[-1800:])
        self.assertRegex(result.stdout, r'TIME_PERIOD=2')
        self.assertIn(' ==> COMMAND LINE:', result.stdout)
        report = self.root / 'envs/converter/ground_network/2026/11/29/env_history_wind_speed_20261129_06.env'
        self.assertIn(f'\n\n ==> APPLICATION INITIALIZATION\n ::: READ ENV SRC FILE: {source}\n'
                      f' ::: PRINT ENV SRC FILE: {source}\n\n Variable', result.stdout)
        self.assertRegex(result.stdout, r'PRIVATE_VALUE +\| hidden-value')
        self.assertIn(f'\n\n ==> APPLICATION SUCCESS\n ::: WRITE ENV DST FILE: {report}\n ::: PRINT ENV DST FILE: {report}\n\n',
                      result.stdout)
        self.assertIn('\n\n ==> APPLICATION RUN\n\n', result.stdout)
        self.assertLess(result.stdout.index('APPLICATION RUN'), result.stdout.index('APPLICATION SUCCESS'))
        self.assertEqual(result.stdout.count(f' {"Variable":<22} | Value'), 2)
        self.assertRegex(result.stdout, r'SOURCE_STATUS +\| success\n\n')
        self.assertNotIn('touch unexpected', result.stdout)
        self.assertLess(result.stdout.rindex('PRINT ENV DST FILE:'), result.stdout.index(' ==> ... END'))
        self.assertLess(result.stdout.index(' ==> ... END'), result.stdout.index(' ==> Bye, Bye'))
        self.assertIn('SOURCE_STATUS=success', report.read_text().splitlines())
        self.assertFalse((self.root / 'unexpected').exists())
        self.assertIn('TIME_PERIOD=2', report.read_text().splitlines())
        path, = (self.root / 'reports/vda/wind_speed').glob('report_*.json')
        self.assertEqual(len(json.loads(path.read_text())['output_files']), 2)

    def test_launcher_dry_run_without_installation(self):
        launcher = APP.with_name('exec_converter_workflow_obs_point2grid_wind_speed.sh')
        env = dict(ROOT_MAIN=str(self.root), PATH=os.environ['PATH'])
        result = subprocess.run(
            [launcher, '--dry-run', '--settings-file', 'my settings.json', 'realtime', '0'],
            cwd=self.root, env=env, capture_output=True, text=True, timeout=10)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(' ==> MODE: realtime', result.stdout.splitlines())
        self.assertIn('TIME_PERIOD=1', result.stdout)
        self.assertIn('\n\n ==> ENV SRC FILE:', result.stdout)
        self.assertNotIn(' | ', result.stdout)
        self.assertIn(r'my\ settings.json -time', result.stdout)
        self.assertNotIn('APPLICATION RUN', result.stdout)
        self.assertEqual(list(self.root.iterdir()), [])

    def test_launcher_settings_folder(self):
        launcher = APP.with_name('exec_converter_workflow_obs_point2grid_wind_speed.sh')
        package = self.root / 'library/package_shybox'
        application = package / APP.relative_to(ROOT)
        env = dict(ROOT_MAIN=str(self.root), PATH=os.environ['PATH'])
        default = Path('/home/idrologia/share/FloodProofs_v4/fp_tools_preprocessing/weather_stations')
        for folder in (default, self.root / 'custom settings'):
            if folder != default:
                env['SHYBOX_OBS_SETTINGS_FOLDER'] = str(folder)
            result = subprocess.run([launcher, '--dry-run'], env=env, capture_output=True,
                                    text=True, timeout=10, check=True)
            command = shlex.split(result.stdout.split(' ==> COMMAND LINE:', 1)[1].splitlines()[0])
            self.assertEqual(Path(command[command.index('-B') + 1]), Path(str(application) + '_main.py'))
            self.assertNotIn(str(self.root / 'data/data_static/obs'), result.stdout)
            self.assertRegex(result.stdout,
                             r' ==> FLAGS: mandatory_flag_src=false mandatory_flag_dst=false print_flag_env=true\n\n'
                             r' ==> COMMAND LINE: .+\n\n ==> Dry run complete')
            self.assertEqual(command[command.index('-settings_file') + 1], str(folder / (APP.name + '_realtime.json')))

    def test_environment_path_formats(self):
        launcher = APP.with_name('exec_converter_workflow_obs_point2grid_wind_speed.sh')
        env = dict(ROOT_MAIN=str(self.root), PATH=os.environ['PATH'],
                   SHYBOX_ENV_DIR_SRC='/in/{run_name}/%Y/%m/%d',
                   SHYBOX_ENV_FILE_TEMPLATE_SRC='{run_variable}_%H.env',
                   SHYBOX_ENV_DIR_DST='/out/{run_variable}/%Y-%j',
                   SHYBOX_ENV_FILE_TEMPLATE_DST='{run_name}_{run_time}.env')
        result = subprocess.run(
            [launcher, '--dry-run', 'history', '2026-11-28 23:00', '2026-11-29 06:00'],
            cwd=self.root, env=env, capture_output=True, text=True, timeout=10, check=True)
        self.assertIn(' ==> MODE: history', result.stdout.splitlines())
        self.assertNotIn('CONVERTER - REALTIME', result.stdout)
        self.assertIn('/in/history/2026/11/29/wind_speed_06.env', result.stdout)
        self.assertIn('/out/wind_speed/2026-333/history_20261129_06.env', result.stdout)
        self.assertNotIn(str(self.root / 'monitoring/converter/ground_network'), result.stdout)

    def test_launcher_exports_paths_without_displaying_them(self):
        launcher = APP.with_name('exec_converter_workflow_obs_point2grid_wind_speed.sh')
        probe = self.root / 'probe'
        probe.write_text('#!/bin/bash\n'
                         '[[ "$PATH_GEO" == "$ROOT_MAIN/data/data_static/obs" && '
                         '"$PATH_MONITORING_REPORT" == "$ROOT_MAIN/monitoring/converter/ground_network" ]]\n')
        probe.chmod(0o700)
        env = dict(ROOT_MAIN=str(self.root), PATH=os.environ['PATH'], SHYBOX_PYTHON=str(probe))
        result = subprocess.run([launcher], env=env, capture_output=True, text=True, timeout=10)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertNotIn('data/data_static/obs', result.stdout)
        self.assertNotIn('monitoring/converter/ground_network', result.stdout)

    def test_mandatory_environment_files(self):
        launcher = APP.with_name('exec_converter_workflow_obs_point2grid_wind_speed.sh')
        args = [launcher, 'history', '2026-11-29 06:00', '2026-11-29 06:00']
        env = dict(ROOT_MAIN=str(self.root), PATH=os.environ['PATH'], SHYBOX_PYTHON='/bin/true')
        for side, label in [('SRC', 'source'), ('DST', 'destination')]:
            required = dict(env, **{'SHYBOX_ENV_MANDATORY_' + side: 'true'})
            result = subprocess.run(args, env=required, capture_output=True, text=True, timeout=10)
            self.assertEqual(result.returncode, 1)
            self.assertIn('mandatory ' + label, result.stderr)
            subprocess.run([*args, '--dry-run'], env=required, capture_output=True, check=True, timeout=10)
            self.assertNotIn('APPLICATION RUN', result.stdout)
            self.assertEqual(list(self.root.iterdir()), [])
        subprocess.run(args, env=env, capture_output=True, check=True, timeout=10)
        subprocess.run(args, env=dict(env, SHYBOX_ENV_MANDATORY_DST='true'),
                       capture_output=True, check=True, timeout=10)
        path, = self.root.rglob('*.env')
        self.assertIn('SOURCE_STATUS=unchecked', path.read_text())

    def test_optional_source_path_on_run_and_skip(self):
        launcher = APP.with_name('exec_converter_workflow_obs_point2grid_wind_speed.sh')
        args = [launcher, 'history', '2026-11-29 06:00', '2026-11-29 06:00']
        source = self.root / 'input.env'
        source.write_text('STATUS=success\nPRIVATE_VALUE=hidden-value\n')
        env = dict(ROOT_MAIN=str(self.root), PATH=os.environ['PATH'], SHYBOX_PYTHON='/bin/true',
                   SHYBOX_ENV_DIR_SRC=str(self.root), SHYBOX_ENV_FILE_TEMPLATE_SRC=source.name)
        for action in ('APPLICATION RUN', 'SKIP CONVERSION'):
            result = subprocess.run(args, env=env, capture_output=True, text=True, timeout=10, check=True)
            self.assertIn(action, result.stdout)
            self.assertEqual(result.stdout.count(f' ::: PRINT ENV SRC FILE: {source}\n'), 1)
            self.assertNotIn('READ ENV SRC FILE', result.stdout)
            self.assertRegex(result.stdout, r'PRIVATE_VALUE +\| hidden-value')
        for options in ([], ['--force']):
            result = subprocess.run([*args, *options], env=dict(env, SHYBOX_ENV_PRINT='false'),
                                    capture_output=True, text=True, timeout=10, check=True)
            self.assertNotIn('PRINT ENV', result.stdout)
            self.assertNotIn(' | ', result.stdout)
            self.assertNotIn('hidden-value', result.stdout)

    def test_existing_destination_skips_unless_forced(self):
        launcher = APP.with_name('exec_converter_workflow_obs_point2grid_wind_speed.sh')
        args = [launcher, 'history', '2026-11-29 06:00', '2026-11-29 06:00']
        env = dict(ROOT_MAIN=str(self.root), PATH=os.environ['PATH'], SHYBOX_PYTHON='/bin/false')
        destination = self.root / 'envs/converter/ground_network/2026/11/29/env_history_wind_speed_20261129_06.env'
        destination.parent.mkdir(parents=True)
        for status in ('success', 'failed'):
            original = f'STATUS={status}\n'
            destination.write_text(original)
            result = subprocess.run(args, env=dict(env, SHYBOX_ENV_MANDATORY_SRC='true'),
                                    capture_output=True, text=True, timeout=10, check=True)
            self.assertEqual(result.stdout.count(' ==> START ...'), 1)
            self.assertLess(result.stdout.index(' ==> START ...'), result.stdout.index('SKIP CONVERSION'))
            self.assertIn(f' ==> APPLICATION SUCCESS\n ::: PRINT ENV DST FILE: {destination}\n\n'
                          ' Variable', result.stdout)
            self.assertRegex(result.stdout, rf'STATUS +\| {status}\n\n ==> SHYBOX')
            self.assertIn(' ==> ... END', result.stdout)
            self.assertNotIn('APPLICATION RUN', result.stdout)
            self.assertNotIn('WRITE ENV DST', result.stdout)
            self.assertEqual(destination.read_text(), original)
        for options, overrides in [(['--force'], {}), (['-f'], {}), ([], {'flag_force': 'true'})]:
            destination.write_text('STATUS=failed\n')
            result = subprocess.run([*args, *options], env=dict(env, SHYBOX_PYTHON='/bin/true', **overrides),
                                    capture_output=True, text=True, timeout=10, check=True)
            self.assertIn('APPLICATION RUN', result.stdout)
            self.assertIn('STATUS=success', destination.read_text().splitlines())

    def test_failed_launcher_writes_status_without_success_banner(self):
        launcher = APP.with_name('exec_converter_workflow_obs_point2grid_wind_speed.sh')
        env = dict(ROOT_MAIN=str(self.root), PATH=os.environ['PATH'], SHYBOX_PYTHON='/bin/false')
        result = subprocess.run([launcher, 'realtime', '0'], env=env, capture_output=True, text=True, timeout=10)
        self.assertEqual(result.returncode, 1)
        self.assertIn(f'PRINT ENV DST FILE: {next(self.root.rglob("*.env"))}\n\n', result.stdout)
        self.assertIn('\n\n ==> APPLICATION RUN\n\n', result.stdout)
        self.assertNotIn('APPLICATION SUCCESS', result.stdout)
        self.assertRegex(result.stdout, r'EXIT_CODE +\| 1\n')
        self.assertNotIn(' ==> Bye, Bye', result.stdout)
        path, = self.root.rglob('*.env')
        self.assertIn('EXIT_CODE=1', path.read_text().splitlines())
