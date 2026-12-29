"""Check the workflow CLI and the files consumed by resource readers."""

from argparse import Namespace
import csv
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

from shybox.monitoring_toolkit.lib_monitoring_memory_handler import load_memory_config
from workflow.monitoring import app_monitoring_system_demo as demo


class TestResourceExamples(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.repo = Path(__file__).resolve().parents[2]

    def run_example(self, module, *args):
        return subprocess.run(
            [sys.executable, '-B', '-m', 'workflow.monitoring.app_monitoring_' + module, *args],
            cwd=self.repo, capture_output=True, text=True, timeout=40,
            env={**os.environ, 'TMPDIR': str(self.root), 'MPLCONFIGDIR': str(self.root / 'mpl')})

    def test_memory_workload_records_allocation_and_release_for_one_pid(self):
        template = self.repo / 'workflow/monitoring/app_monitoring_memory_workload.json'
        settings = json.loads(template.read_text())
        config = settings['configuration']['memory_workload']
        config.update(output={'folder_name': 'samples'}, interval_seconds=0.1, plot=False)
        path = self.root / 'workload.json'
        path.write_text(json.dumps(settings))
        result = self.run_example('memory_workload', '-settings_file', str(path),
                                  '--memory-mib', '16', '--seconds', '0.2')
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        output = self.root / 'samples'
        rows = []
        for csv_file in sorted(output.glob('memory_*.csv')):
            with csv_file.open() as stream:
                rows.extend(csv.DictReader(stream))
        self.assertGreaterEqual(len(rows), 3)
        self.assertEqual(len({row['pids'] for row in rows}), 1)
        self.assertTrue(all(row['process_count'] == '1' for row in rows))
        rss = [float(row['rss_mib']) for row in rows]
        self.assertGreater(max(rss) - rss[0], 12)
        self.assertGreater(max(rss) - rss[-1], 12)
        final = json.loads((output / 'memory.latest.json').read_text())['targets'][0]
        self.assertEqual(final['peak_rss_mib'], max(rss))

    @patch('workflow.monitoring.app_monitoring_system_workload.available_bytes', return_value=64 * 2**20)
    def test_memory_workload_rejects_excessive_allocations(self, available):
        from workflow.monitoring.app_monitoring_system_workload import memory_buffer

        for size in (0, -1, 33, 4097, 1.5):
            with self.subTest(size=size), self.assertRaises(ValueError):
                with memory_buffer(size):
                    self.fail('Invalid memory request was allocated')

    def test_memory_templates_resolve_paths_from_settings_folder(self):
        folder = self.repo / 'workflow/monitoring'
        for suffix, interval, output in [('example', 5, 'exec/monitoring_ram'),
                                         ('demo', 2, 'hydrapp/demo/memory'),
                                         ('system', 5, 'exec/monitoring_ram')]:
            with self.subTest(suffix=suffix):
                config = load_memory_config(folder / f'app_monitoring_memory_{suffix}.json')
                self.assertEqual(config['interval_seconds'], interval)
                self.assertEqual(Path(config['output']['folder_name']), self.repo / output)
                self.assertEqual(config.get('system', {}).get('enabled', False), suffix == 'system')

    def test_summary_template_and_legacy_settings_produce_same_applications(self):
        template = self.repo / 'workflow/monitoring/app_monitoring_lifecycle_summary.json'
        settings = json.loads(template.read_text())
        legacy = self.root / 'summary.json'
        config = settings['configuration']['monitoring']
        config['folder'] = str(self.root / 'missing')
        legacy.write_text(json.dumps({'monitoring': config}))
        wrapped = self.root / 'wrapped.json'
        wrapped.write_text(json.dumps(settings))
        for file in (wrapped, legacy):
            result = subprocess.run(
                [sys.executable, '-B', '-m', 'shybox.monitoring_toolkit', '--config', str(file)],
                cwd=self.repo, capture_output=True, text=True, timeout=15)
            self.assertEqual(result.returncode, 0, result.stderr)
            apps = json.loads(result.stdout)['applications']
            self.assertEqual({app['id'] for app in apps}, set(config['applications']))

    def test_memory_settings_aliases_and_pid_override(self):
        settings = self.root / 'memory.json'
        settings.write_text(json.dumps({
            'memory_monitoring': {'processes': {'unused': {'name': 'missing-target'}},
                                  'output': {'folder_name': 'samples'}},
            'log': {'path': str(self.root), 'file_name': 'sample.log', 'handlers': ['file']},
        }))
        for flag in ('-settings_file', '--config'):
            result = self.run_example('memory_example', flag, str(settings), '--samples', '1',
                                      '--pid', str(os.getpid()))
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        output = self.root / 'samples'
        snapshot = json.loads((output / 'memory.latest.json').read_text())
        self.assertIn(os.getpid(), [p['pid'] for p in snapshot['targets'][0]['processes']])
        self.assertTrue(list(output.glob('memory_*.csv')))
        self.assertIn('Application completed successfully.', (self.root / 'sample.log').read_text())

    def test_native_report_time_and_json_stdout(self):
        config = json.loads((self.repo / 'workflow/monitoring/app_monitoring_system_example.json').read_text())
        config = config['configuration']['system_monitoring']
        config['process']['name'] = 'app_monitoring_system_example'
        for key in ('ancillary', 'destination', 'figure'):
            config['report'][key]['folder_name'] = 'reports'
        settings = self.root / 'native.json'
        settings.write_text(json.dumps(config))
        result = self.run_example('system_example', '-settings_file', str(settings), '-time', '2026-12-23 09:00')
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        report = json.loads(result.stdout)
        self.assertTrue(report['available'])
        self.assertEqual(Path(report['csv']), self.root / 'reports/system_202612230900.csv')
        self.assertTrue(Path(report['csv']).is_file())

    @patch.object(demo, 'MonitoringSystemManager')
    @patch('shybox.monitoring_toolkit.lib_monitoring_application.subprocess.Popen')
    def test_demo_cleans_up_its_workload_on_failure(self, popen, monitor):
        settings = self.repo / 'workflow/monitoring/app_monitoring_system_example.json'
        process = popen.return_value
        process.poll.return_value = None
        monitor.return_value.run.side_effect = RuntimeError('report failed')
        args = Namespace(settings_file=settings, output=self.root, time=None)
        with self.assertRaisesRegex(RuntimeError, 'report failed'):
            demo.run_application(json.loads(settings.read_text()), args, Mock())
        process.terminate.assert_called_once_with()
        process.wait.assert_called_once_with(timeout=5)
