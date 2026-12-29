"""Exercise the two report applications in separate processes."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


class TestReportExamples(unittest.TestCase):
    def test_handover(self):
        root = Path(__file__).resolve().parents[2]
        with tempfile.TemporaryDirectory() as folder:
            config = Path(folder) / 'settings.json'
            settings = json.loads((root / 'workflow/monitoring/app_monitoring_report_example.json').read_text())
            config.write_text(json.dumps(settings))
            env = dict(os.environ, PYTHONPATH=str(root), TMPDIR=folder, MODEL_NAME='demo_model')

            def launch(step, *args):
                result = subprocess.run(
                    [sys.executable, '-B', '-m', 'workflow.monitoring.app_monitoring_report_' + step,
                     '--config', str(config), '-time', '2026-12-29 06:00', *args],
                    env=env, cwd=folder, capture_output=True, text=True, timeout=15)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                return result.stdout + result.stderr

            output = launch('writer')
            self.assertIn('Rainfall report writer (Version:', output)
            self.assertIn('TIME ELAPSED:', output)
            path = Path(folder) / 'reports/rainfall/report_20261229_06.json'
            original = json.loads(path.read_text())
            data = Path(folder) / 'data/rainfall/rainfall_mm_20261229_06.json'
            self.assertEqual(original['output_files'], [str(data)])
            self.assertEqual(json.loads(data.read_text()), [5, 12, 8])
            env.pop('MODEL_NAME')
            settings['configuration']['monitoring']['report']['variables']['domain'] = 'changed'
            config.write_text(json.dumps(settings))
            launch('writer')
            self.assertEqual(json.loads(path.read_text()), original)
            output = launch('reader')
            self.assertIn('Rainfall report reader (Version:', output)
            self.assertIn('demo_model', output)
            summary = json.loads(path.with_name('summary_' + path.name).read_text())
            self.assertEqual(summary['source_execution_id'], original['execution_id'])
            self.assertEqual(summary['variables'], {'domain': 'marche', 'unit': 'mm', 'total': 25})
            for key in ('priority', 'flags', 'variables'):
                settings['configuration'].pop(key)
            settings['configuration']['log'] = {'file_name': 'writer.log', 'handlers': ['file']}
            config.write_text(json.dumps(settings))
            launch('writer', '-f')
            launch('reader')
            log = Path(folder) / 'shybox/logs/writer.log'
            self.assertIn('TIME ELAPSED:', log.read_text())
            self.assertNotEqual(json.loads(path.read_text())['execution_id'], original['execution_id'])
