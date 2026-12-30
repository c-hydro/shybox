"""Tests for the Bash observation downloader launcher."""

import fcntl
import json
import os
import shlex
import shutil
import subprocess
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo


LAUNCHER = Path(__file__).resolve().parents[2] / 'workflow/downloader/exec_downloader_workflow_obs_ws.sh'
CVA_LAUNCHER = LAUNCHER.with_name('exec_downloader_workflow_obs_dam.sh')


@unittest.skipUnless(shutil.which('flock'), 'flock is required')
class TestDownloaderLauncher(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.locks = self.root / 'locks'
        self.reports = self.root / 'reports'
        self.invocation = self.root / 'invocation.json'
        python = self.root / 'python'
        python.write_text(
            '#!/usr/bin/env python3\n'
            'import json, os, sys\n'
            'from pathlib import Path\n'
            'with Path(os.environ["LAUNCHER_TEST_INVOCATION"]).open("x") as output:\n'
            '    json.dump({\n'
            '        "args": sys.argv[1:], "time_run": os.environ["TIME_RUN"],\n'
            '        "time_period": os.environ["TIME_PERIOD"],\n'
            '        "domain": os.environ["DOMAIN_NAME"], "data": os.environ["PATH_DATA"],\n'
            '        "log": os.environ["PATH_LOG"],\n'
            '    }, output)\n'
            'sys.exit(int(os.environ.get("LAUNCHER_TEST_EXIT_CODE", "0")))\n',
            encoding='utf-8',
        )
        python.chmod(0o700)
        self.env = {
            **os.environ,
            'SHYBOX_PYTHON': str(python),
            'SHYBOX_CONDA_ENV': 'shybox_base_libraries',
            'SHYBOX_LOCK_DIR': str(self.locks),
            'SHYBOX_REPORT_DIR': str(self.reports),
            'PATH_LOG': str(self.root / 'logs'),
            'PATH_DATA': str(self.root / 'data'),
            'LAUNCHER_TEST_INVOCATION': str(self.invocation),
        }
        self.env.pop('TIME_PERIOD', None)
        self.env.pop('SHYBOX_RUN_VARIABLE', None)
        self.env.pop('SHYBOX_OBS_SETTINGS_FILE', None)
        self.env.pop('LAUNCHER_TEST_EXIT_CODE', None)

    def launch(self, *args, launcher=LAUNCHER):
        return subprocess.run(
            [str(launcher), *args], cwd=self.root, env=self.env,
            capture_output=True, text=True, timeout=15,
        )

    def read_report(self, name):
        keys = ('STATUS', 'RUN_NAME', 'RUN_VARIABLE', 'TIME_RUN', 'TIME_START', 'TIME_END', 'TIME_PERIOD',
                'EXECUTION_TIME', 'EXIT_CODE')
        result = subprocess.run(
            ['bash', '-ec', 'source "$1"; shift; for name; do printf "%s\\n" "${!name}"; done',
             'bash', str(self.reports / name), *keys],
            capture_output=True, text=True, check=True,
        )
        return dict(zip(keys, result.stdout.splitlines(), strict=True))

    def test_settings_folder_override(self):
        folder = self.root / 'server settings'
        self.env['SHYBOX_OBS_SETTINGS_FOLDER'] = str(folder)
        for script, profile in ((LAUNCHER, 'ws_vda'), (CVA_LAUNCHER, 'dam_cva')):
            result = self.launch('--dry-run', launcher=script)
            self.assertEqual(result.returncode, 0, result.stderr)
            command = shlex.split(result.stdout.split(' ==> COMMAND LINE:', 1)[1].splitlines()[0])
            self.assertEqual(command[command.index('-settings_file') + 1],
                             str(folder / f'app_downloader_workflow_obs_{profile}_server.json'))

    def test_optional_environment_tables(self):
        self.env.update(SHYBOX_ENV_DIR_SRC=str(self.root), SHYBOX_ENV_FILE_TEMPLATE_SRC='input.env',
                        SHYBOX_ENV_MANDATORY_SRC='true', LAUNCHER_TEST_EXIT_CODE='17')
        (self.root / 'input.env').write_text('STATUS=success\nNOTE=$(touch unexpected)\nLABEL=a=b')
        for script in (LAUNCHER, CVA_LAUNCHER):
            for enabled in (False, True):
                self.env['SHYBOX_ENV_PRINT'] = str(enabled).lower()
                result = self.launch('--force', 'history', '2026-11-25 11:00', '2026-11-25 14:00', launcher=script)
                self.assertEqual(result.returncode, 17, result.stderr)
                self.invocation.unlink()
                for text in ('PRINT ENV SRC FILE:', 'PRINT ENV DST FILE:', '| a=b', '| failed', '| 17', '| success'):
                    self.assertEqual(text in result.stdout, enabled, text)
                self.assertFalse((self.root / 'unexpected').exists())

    def test_no_source_by_default(self):
        for key in ('SHYBOX_ENV_DIR_SRC', 'SHYBOX_ENV_FILE_TEMPLATE_SRC', 'SHYBOX_ENV_MANDATORY_SRC'):
            self.env.pop(key, None)
        for script, variable in ((LAUNCHER, 'rain'), (CVA_LAUNCHER, 'dam')):
            with self.subTest(script=script):
                result = self.launch('history', '2026-11-25 11:00', '2026-11-25 14:00', launcher=script)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn('ENV SRC FILE: not configured', result.stdout)
                self.invocation.unlink()
                record = self.reports / f'env_history_{variable}_20261125_14.env'
                self.assertIn("ENV_FILE_SRC=''", record.read_text().splitlines())
                self.assertIn('SOURCE_STATUS=unavailable', record.read_text().splitlines())

    def test_existing_destination_skips_until_forced(self):
        args = ('history', '2026-11-25 11:00', '2026-11-25 14:00')
        self.reports.mkdir()
        self.env['SHYBOX_ENV_PRINT'] = 'true'
        for script, label in ((LAUNCHER, 'rain'), (CVA_LAUNCHER, 'dam')):
            report = self.reports / f'env_history_{label}_20261125_14.env'
            report.write_text('STATUS=failed\n')
            self.env['flag_force'] = 'false'
            result = self.launch(*args, launcher=script)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn(' ::: SKIP DOWNLOAD:', result.stdout)
            self.assertIn(' ==> APPLICATION SUCCESS\n ::: PRINT ENV DST FILE:', result.stdout)
            self.assertNotIn('WRITE ENV DST', result.stdout)
            self.assertFalse(self.invocation.exists())
            self.assertEqual(report.read_text(), 'STATUS=failed\n')
            self.env['flag_force'] = 'true'
            result = self.launch(*args, launcher=script)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn(' ==> APPLICATION RUN\n\n', result.stdout)
            self.assertIn(' ==> APPLICATION SUCCESS\n ::: WRITE ENV DST FILE:', result.stdout)
            self.assertIn('STATUS=success', report.read_text().splitlines())
            self.invocation.unlink()

    def test_environment_paths_and_checks(self):
        self.env.pop('SHYBOX_REPORT_DIR')
        self.env.update(ROOT_MAIN=str(self.root), SHYBOX_ENV_MANDATORY_SRC='true',
                        SHYBOX_ENV_DIR_SRC=str(self.root / 'input/{run_name}/%Y-%j'),
                        SHYBOX_ENV_FILE_TEMPLATE_SRC='{run_variable}_%H.env')
        args = ('history', '2026-11-24 23:00', '2026-11-25 14:00')
        for script, variable in ((LAUNCHER, 'rain'), (CVA_LAUNCHER, 'dam')):
            with self.subTest(script=script):
                src = self.root / f'input/history/2026-329/{variable}_14.env'
                dst = self.root / f'envs/downloader/ground_network/2026/11/25/env_history_{variable}_20261125_14.env'
                preview = self.launch('--dry-run', *args, launcher=script)
                self.assertEqual(preview.returncode, 0, preview.stderr)
                self.assertIn(str(src), preview.stdout)
                self.assertIn(str(dst), preview.stdout)
                self.assertFalse(dst.parent.exists())
                self.assertFalse(self.invocation.exists())
                self.assertIn('mandatory source', self.launch(*args, launcher=script).stderr)
        self.env['SHYBOX_ENV_MANDATORY_SRC'] = 'false'
        self.env['SHYBOX_ENV_MANDATORY_DST'] = 'true'
        for script in (LAUNCHER, CVA_LAUNCHER):
            self.assertIn('mandatory destination', self.launch(*args, launcher=script).stderr)

    def test_cva_realtime_uses_the_dam_server_profile(self):
        self.env.pop('PATH_DATA')
        zone = ZoneInfo('Europe/Rome')
        before = datetime.now(zone).strftime('%Y-%m-%d %H:00')
        result = self.launch(launcher=CVA_LAUNCHER)
        after = datetime.now(zone).strftime('%Y-%m-%d %H:00')

        self.assertEqual(result.returncode, 0, result.stderr)
        invocation = json.loads(self.invocation.read_text())
        folder = '/home/idrologia/share/FloodProofs_v4'
        self.assertEqual(invocation['args'], [
            '-B', f'{folder}/library/package_shybox/workflow/downloader/app_downloader_workflow_obs_dam_main.py',
            '-settings_file', f'{folder}/library/package_shybox/workflow/downloader/app_downloader_workflow_obs_dam_cva_server.json',
            '-time', invocation['time_run'],
        ])
        self.assertEqual(invocation['data'], f'{folder}/data/data_dynamic/source/ground_network/dams/')
        self.assertIn(invocation['time_run'], {before, after})
        self.assertEqual(invocation['time_period'], '4')
        hour = datetime.fromisoformat(invocation['time_run']).strftime('%Y%m%d_%H')
        self.assertTrue((self.locks / f'lock_realtime_dam_{hour}.lock').is_file())
        report = self.read_report(f'env_realtime_dam_{hour}.env')
        self.assertEqual((report['STATUS'], report['RUN_VARIABLE']), ('success', 'dam'))

    def test_cva_history_records_failure_and_accepts_a_run_label(self):
        self.env.update(LAUNCHER_TEST_EXIT_CODE='17', SHYBOX_RUN_VARIABLE='turbine_discharge')
        settings = CVA_LAUNCHER.with_name('app_downloader_workflow_obs_dam_local.json')
        start, end = '2026-11-25 11:00', '2026-11-25 14:00'
        result = self.launch('--settings-file', str(settings), 'history', start, end, launcher=CVA_LAUNCHER)

        self.assertEqual(result.returncode, 17, result.stderr)
        invocation = json.loads(self.invocation.read_text())
        self.assertEqual(invocation['args'][-4:], ['-settings_file', str(settings), '-time', end])
        self.assertEqual((invocation['time_run'], invocation['time_period']), (end, '3'))
        self.assertTrue((self.locks / 'lock_history_turbine_discharge_20261125_14.lock').is_file())
        report = self.read_report('env_history_turbine_discharge_20261125_14.env')
        self.assertEqual((report['TIME_START'], report['TIME_END']), (start, end))
        self.assertEqual((report['STATUS'], report['EXIT_CODE']), ('failed', '17'))

    def test_cva_history_preserves_the_report_while_locked(self):
        self.locks.mkdir()
        self.reports.mkdir()
        report = self.reports / 'env_history_dam_20261125_14.env'
        report.write_text('STATUS=running\n', encoding='utf-8')
        with (self.locks / 'lock_history_dam_20261125_14.lock').open('a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            result = self.launch('history', '2026-11-25 11:00', '2026-11-25 14:00', launcher=CVA_LAUNCHER)

        self.assertEqual(result.returncode, 75, result.stderr)
        self.assertEqual(report.read_text(encoding='utf-8'), 'STATUS=running\n')
        self.assertFalse(self.invocation.exists())

    def test_realtime_floors_current_hour_and_defaults_to_four(self):
        zone = ZoneInfo('Europe/Rome')
        before = datetime.now(zone).strftime('%Y-%m-%d %H:00')
        result = self.launch()
        after = datetime.now(zone).strftime('%Y-%m-%d %H:00')
        self.assertEqual(result.returncode, 0, result.stderr)
        command_line = next(line for line in result.stdout.splitlines() if line.startswith(' ==> COMMAND LINE:'))
        invocation = json.loads(self.invocation.read_text())
        self.assertEqual(shlex.split(command_line.split(':', 1)[1]), [self.env['SHYBOX_PYTHON'], *invocation['args']])
        self.assertIn(' ==> START ...', result.stdout)
        self.assertIn(' ==> ... END', result.stdout)
        self.assertIn(' ==> Bye, Bye', result.stdout)
        report_file, = self.reports.glob('env_realtime_*.env')
        report = self.read_report(report_file.name)
        self.assertIn(report['TIME_RUN'], {before, after})
        self.assertEqual(report['TIME_PERIOD'], '4')
        self.assertEqual(report['RUN_VARIABLE'], 'rain')
        self.assertEqual((report['RUN_NAME'], report['STATUS'], report['EXIT_CODE']), ('realtime', 'success', '0'))
        self.assertEqual(
            json.loads(self.invocation.read_text())['args'],
            [
                '-B',
                '/home/idrologia/share/FloodProofs_v4/library/package_shybox/workflow/downloader/'
                'app_downloader_workflow_obs_ws_main.py',
                '-settings_file',
                '/home/idrologia/share/FloodProofs_v4/library/package_shybox/workflow/downloader/'
                'app_downloader_workflow_obs_ws_vda_server.json',
                '-time', report['TIME_RUN'],
            ],
        )
        run_time = datetime.fromisoformat(report['TIME_RUN'])
        self.assertEqual(run_time - datetime.fromisoformat(report['TIME_START']), timedelta(hours=4))
        hour = run_time.strftime('%Y%m%d_%H')
        self.assertTrue((self.locks / f'lock_realtime_rain_{hour}.lock').is_file())
        self.assertEqual(report_file.name, f'env_realtime_rain_{hour}.env')

    def test_history_passes_end_and_duration_and_records_app_failure(self):
        self.env['LAUNCHER_TEST_EXIT_CODE'] = '17'
        start, end = '2026-11-25 11:00', '2026-11-25 14:00'
        settings = LAUNCHER.with_name('app_downloader_workflow_obs_ws_local.json')
        result = self.launch('history', start, end, '--settings-file', str(settings))
        self.assertEqual(result.returncode, 17, result.stderr)
        self.assertNotIn(' ==> ... END', result.stdout)
        invocation = json.loads(self.invocation.read_text())
        self.assertEqual(invocation['args'][-4:], ['-settings_file', str(settings), '-time', end])
        self.assertEqual((invocation['time_run'], invocation['time_period']), (end, '3'))
        report = self.read_report('env_history_rain_20261125_14.env')
        self.assertEqual((report['TIME_START'], report['TIME_END']), (start, end))
        self.assertEqual((report['STATUS'], report['EXIT_CODE']), ('failed', '17'))
        self.assertGreaterEqual(int(report['EXECUTION_TIME']), 0)

    def test_history_rejects_non_hourly_dates(self):
        result = self.launch('history', '2026-11-25 11:30', '2026-11-25 14:00')
        self.assertEqual(result.returncode, 2)
        self.assertIn('hourly dates', result.stderr)
        self.assertFalse(self.invocation.exists())

    def test_launcher_exports_the_server_defaults(self):
        for name in ('DOMAIN_NAME', 'PATH_DATA', 'PATH_LOG'):
            self.env.pop(name, None)
        result = self.launch()
        self.assertEqual(result.returncode, 0, result.stderr)
        invocation = json.loads(self.invocation.read_text())
        folder = '/home/idrologia/share/FloodProofs_v4'
        self.assertEqual(invocation['domain'], 'vda')
        self.assertEqual(invocation['data'], f'{folder}/data/data_dynamic/source/ground_network/weather_stations/')
        self.assertEqual(invocation['log'], f'{folder}/logs/downloader/ground_network/')

    def test_lock_contention_preserves_the_existing_record(self):
        self.locks.mkdir()
        self.reports.mkdir()
        report = self.reports / 'env_history_rain_20261125_14.env'
        report.write_text('STATUS=running\n', encoding='utf-8')
        with (self.locks / 'lock_history_rain_20261125_14.lock').open('a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            result = self.launch('history', '2026-11-25 11:00', '2026-11-25 14:00')
        self.assertEqual(result.returncode, 75, result.stderr)
        self.assertEqual(report.read_text(encoding='utf-8'), 'STATUS=running\n')
        self.assertFalse(self.invocation.exists())

    def test_run_variable_changes_the_lock_and_report_names(self):
        self.env['SHYBOX_RUN_VARIABLE'] = 'snow'
        result = self.launch('history', '2026-11-25 14:00', '2026-11-25 14:00')

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue((self.locks / 'lock_history_snow_20261125_14.lock').is_file())
        report = self.read_report('env_history_snow_20261125_14.env')
        self.assertEqual(report['RUN_VARIABLE'], 'snow')

    def test_force_runs_despite_contention_and_preserves_the_original_lock_and_report(self):
        self.locks.mkdir()
        self.reports.mkdir()
        start, end = '2026-11-25 11:00', '2026-11-25 14:00'
        for launcher, label, option in ((LAUNCHER, 'rain', '-f'), (CVA_LAUNCHER, 'dam', '--force')):
            with self.subTest(launcher=launcher.name):
                report = self.reports / f'env_history_{label}_20261125_14.env'
                report.write_text('STATUS=running\n', encoding='utf-8')
                lock_path = self.locks / f'lock_history_{label}_20261125_14.lock'
                with lock_path.open('a') as lock:
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    result = self.launch(option, 'history', start, end, launcher=launcher)
                    self.assertEqual(result.returncode, 0, result.stderr)
                    self.assertIn('Forcing run despite held lock', result.stderr)
                    blocked = self.launch('history', start, end, launcher=launcher)
                    self.assertEqual(blocked.returncode, 75, blocked.stderr)

                self.assertEqual(report.read_text(encoding='utf-8'), 'STATUS=running\n')
                forced_report, = self.reports.glob(f'{report.stem}_forced_*.env')
                record = self.read_report(forced_report.name)
                self.assertEqual((record['STATUS'], record['TIME_RUN']), ('success', end))
                self.invocation.unlink()

    def test_force_uses_the_normal_report_when_the_lock_is_available(self):
        result = self.launch('history', '2026-11-25 14:00', '2026-11-25 14:00', '-f')

        self.assertEqual(result.returncode, 0, result.stderr)
        report, = self.reports.glob('*.env')
        self.assertEqual(report.name, 'env_history_rain_20261125_14.env')

    def test_unavailable_conda_is_recorded_before_running_the_app(self):
        self.env.pop('SHYBOX_PYTHON')
        self.env['SHYBOX_CONDA_BIN'] = str(self.root / 'missing-conda')
        result = self.launch('history', '2026-11-25 14:00', '2026-11-25 14:00')
        self.assertEqual(result.returncode, 127)
        report = self.read_report('env_history_rain_20261125_14.env')
        self.assertEqual((report['STATUS'], report['EXIT_CODE'], report['TIME_PERIOD']), ('failed', '127', '0'))
        self.assertFalse(self.invocation.exists())

    def test_default_launch_uses_the_configured_interpreter_directly(self):
        self.env['ROOT_MAIN'] = str(self.root)
        interpreter = self.root / 'library/conda_shybox_base/envs/shybox_base_libraries/bin/python'
        interpreter.parent.mkdir(parents=True)
        interpreter.symlink_to(self.env.pop('SHYBOX_PYTHON'))
        self.env.pop('SHYBOX_CONDA_BIN', None)
        result = self.launch('history', '2026-11-25 14:00', '2026-11-25 14:00')

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue(self.invocation.is_file())

    def test_unavailable_named_environment_is_recorded_before_running_the_app(self):
        conda = self.root / 'conda'
        conda.write_text('#!/bin/bash\n[[ "$*" == "run --no-capture-output --name unavailable-env python -B "* ]]\nexit 1\n',
                         encoding='utf-8')
        conda.chmod(0o700)
        self.env.pop('SHYBOX_PYTHON')
        self.env['SHYBOX_CONDA_BIN'] = str(conda)
        self.env['SHYBOX_CONDA_ENV'] = 'unavailable-env'
        result = self.launch('history', '2026-11-25 14:00', '2026-11-25 14:00')
        self.assertEqual(result.returncode, 1)
        report = self.read_report('env_history_rain_20261125_14.env')
        self.assertEqual((report['STATUS'], report['EXIT_CODE']), ('failed', '1'))
        self.assertFalse(self.invocation.exists())
