import os
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
from unittest.mock import Mock, patch

from shybox.monitoring_toolkit import RunReport, load_variables, read_report, write_report


class TestRunReport(unittest.TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.options = dict(run_time='2026-12-28T12:00:00Z')
        self.report = RunReport(self.root, **self.options)

    def test_explicit_open_and_close(self):
        other = RunReport(self.root, **self.options)
        self.assertTrue(self.report.open())
        self.assertEqual(other.read()['execution'], 'running')
        self.assertFalse(other.open())
        with self.assertRaises(RuntimeError):
            other.close()
        self.report.variables['count'] = 3
        done = self.report.close()
        self.assertEqual(done['execution'], 'done')
        self.assertEqual(load_variables(self.report.path), {'count': 3})
        self.assertFalse(other.open())
        self.assertEqual(other.record, done)
        with self.assertRaises(RuntimeError):
            self.report.close()

    def test_explicit_failure_and_retry(self):
        self.assertTrue(self.report.open())
        self.report.close(error=ValueError('bad input'))
        self.assertEqual(self.report.read()['execution'], 'failed')
        self.assertTrue(self.report.open())
        self.assertEqual(self.report.close()['execution'], 'done')

    def test_replaced_report_cannot_be_closed(self):
        self.assertTrue(self.report.open())
        self.report.path.unlink()
        replacement = RunReport(self.root, **self.options)
        self.assertTrue(replacement.open())
        with self.assertRaises(RuntimeError):
            self.report.close()
        self.assertEqual(replacement.read()['execution'], 'running')
        replacement.close()

    def test_running_and_done_skip(self):
        started, release = Event(), Event()

        def work():
            started.set()
            self.assertTrue(release.wait(5))

        second = RunReport(self.root, **self.options)
        with ThreadPoolExecutor(1) as pool:
            future = pool.submit(self.report.run, work)
            try:
                self.assertTrue(started.wait(5))
                self.assertEqual(second.run(self.fail)['execution'], 'running')
                forced = RunReport(self.root, force=True, **self.options)
                self.assertEqual(forced.run(self.fail)['execution'], 'running')
            finally:
                release.set()
            done = future.result()
        self.assertEqual(done['execution'], 'done')
        self.assertEqual(second.run(self.fail), done)
        self.assertEqual(second.path.name, 'report_20261228_12.json')

    def test_failure_retries(self):
        with self.assertRaises(RuntimeError):
            self.report.run(Mock(side_effect=RuntimeError))
        failed = self.report.read()
        self.assertEqual(failed['execution'], 'failed')
        done = self.report.run(lambda: None)
        self.assertEqual(done['execution'], 'done')
        self.assertNotEqual(done['execution_id'], failed['execution_id'])

    def test_files_and_handover(self):
        source, dest = self.root / 'in', self.root / 'out'
        report = RunReport(self.root,
                           variables={'domain': 'marche'}, environment=['MODEL'], **self.options)
        self.assertIsNone(report.read())
        self.assertFalse(report.open(input_files=[source]))
        self.assertEqual(report.record['execution'], 'input_not_available')
        self.assertEqual(report.read()['missing_files'], [str(source)])
        source.touch()
        self.assertTrue(report.open(input_files=source))
        self.assertEqual(report.read()['output_files'], [])
        self.assertEqual(report.close(output_files=dest)['execution'], 'output_not_available')
        self.assertEqual(report.read()['missing_files'], [str(dest)])
        with patch.dict(os.environ, MODEL='hmc', SECRET='hidden'):
            self.assertTrue(report.open(input_files=[source]))
            dest.write_text('data')
            report.close(output_files=[dest])
        saved = report.read()
        self.assertEqual(saved['execution'], 'done')
        self.assertEqual(saved['input_files'], [str(source)])
        self.assertEqual(saved['output_files'], [str(dest)])
        self.assertEqual(saved['environment'], {'MODEL': 'hmc'})
        self.assertEqual(saved['variables'], {'domain': 'marche'})
        self.assertEqual(load_variables(report.path), {'domain': 'marche'})
        dest.unlink()
        self.assertEqual(report.run(self.fail), saved)

    def test_read_previous_file_fields(self):
        write_report(self.report.path, {'execution': 'done', 'source_files': ['in'],
                                        'destination_files': ['out']})
        saved = self.report.read()
        self.assertEqual(saved['input_files'], ['in'])
        self.assertEqual(saved['output_files'], ['out'])

    def test_standalone_handover(self):
        path = self.report.path
        values = {'domain': 'marche', 'members': [1, 2], 'enabled': True}
        record = {'execution': 'done', 'variables': values,
                  'environment': {'MODEL': 'hmc', 'OTHER': 'hidden', 'EMPTY': None}}
        write_report(path, record)
        self.assertEqual(read_report(path), record)
        with patch.dict(os.environ, {}, clear=True):
            self.assertEqual(load_variables(path), values)
            self.assertEqual(dict(os.environ), {})
            load_variables(path, environment=['MODEL', 'EMPTY'])
            self.assertEqual(dict(os.environ), {'MODEL': 'hmc'})
            os.environ['MODEL'] = 'local'
            load_variables(path, environment='MODEL')
            self.assertEqual(os.environ['MODEL'], 'local')
            load_variables(path, environment='MODEL', overwrite=True)
            self.assertEqual(os.environ['MODEL'], 'hmc')

    def test_protect_unfinished_report(self):
        path = self.report.path
        with self.assertRaises(FileNotFoundError):
            read_report(path)
        with self.assertRaises(ValueError):
            write_report(path, {'execution': 'done', 'variables': []})
        write_report(path, {'execution': 'running', 'environment': {'MODEL': 'new'}})
        with patch.dict(os.environ, MODEL='old'):
            with self.assertRaises(RuntimeError):
                load_variables(path, environment='MODEL', overwrite=True)
            self.assertEqual(os.environ['MODEL'], 'old')
        with self.assertRaises(RuntimeError):
            write_report(path, {'execution': 'done'})

    def test_invalid_report_preserved(self):
        self.report.path.write_text('{}')
        with self.assertRaises(ValueError):
            self.report.run(self.fail)
        self.assertEqual(self.report.path.read_text(), '{}')
