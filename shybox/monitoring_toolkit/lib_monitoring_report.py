"""
Library Features:

Name:          lib_monitoring_report
Author(s):     Fabio Delogu (fabio.delogu@cimafoundation.org)
Date:          '20261228'
Version:       '1.0.0'

# Version history
# 1.0.0 (2026-12-28) First release of the run report library in SHYBOX.
"""

# ----------------------------------------------------------------------------------------------------------------------
# libraries
import json
import os
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from uuid import uuid4

from shybox.monitoring_toolkit.lib_monitoring_common import time_string, utc_now, write_status
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# helper to organize paths
def _paths(files):
    if isinstance(files, (str, os.PathLike)):
        files = [files]
    return [str(Path(item).absolute()) for item in files]

# helper to missing paths
def _missing(paths):
    return [item for item in paths if not Path(item).is_file()]

# helper to validate report
def _validate_report(record):
    if not isinstance(record, dict) or record.get('execution') not in (
            'running', 'done', 'failed', 'input_not_available', 'output_not_available'):
        raise ValueError('Invalid report execution state')
    for section in ('variables', 'environment'):
        if not isinstance(record.get(section, {}), dict):
            raise ValueError(f'Report {section} must be a JSON object')
    for key, value in record.get('environment', {}).items():
        if not isinstance(key, str) or not key or '=' in key or '\0' in key:
            raise ValueError('Invalid environment variable name')
        if value is not None and (not isinstance(value, str) or '\0' in value):
            raise ValueError(f'Invalid environment value for {key}')
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# helper to lock report and not restart
@contextmanager
def _report_lock(path):
    # Atomic replacement changes the JSON inode, so lock a stable sibling.
    import fcntl

    path.parent.mkdir(parents=True, exist_ok=True)
    with path.with_name(path.name + '.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# method to write report
def write_report(path, record):
    """Atomically save a report dictionary without replacing an active run."""
    _validate_report(record)
    path = Path(path)
    with _report_lock(path):
        if path.exists() and read_report(path)['execution'] == 'running':
            raise RuntimeError(f'Cannot overwrite running report: {path}')
        return write_status(path, record)
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# method to read report
def read_report(path, *, require_done=False):
    """Read a JSON report by exact file path, optionally requiring success."""
    with Path(path).open(encoding='utf-8') as stream:
        record = json.load(stream)
    _validate_report(record)
    # Expose current file names when reading reports written by earlier workflows.
    for old, new in (('source_files', 'input_files'), ('destination_files', 'output_files')):
        if old in record and new not in record:
            record[new] = record[old]
    if require_done and record['execution'] != 'done':
        raise RuntimeError(f"Report {path} is {record['execution']}")
    return record
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# method to load variables
def load_variables(path, *, environment=(), overwrite=False):
    """Return completed run variables and optionally restore named environment values."""
    record = read_report(path, require_done=True)
    names = (environment,) if isinstance(environment, str) else environment
    for name in names:
        value = record.get('environment', {}).get(name)
        if value is not None and (overwrite or name not in os.environ):
            os.environ[name] = value
    return record.get('variables', {})
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# class monitoring run report
class RunReport:
    """Use one JSON path per procedure and logical run. Use open()/close() or run()."""

    # init the report class
    def __init__(self, path, *, run_time=None, file_name='report_%Y%m%d_%H.json',
                 variables=None, environment=(), force=False):
        if not isinstance(force, bool):
            raise TypeError('force must be a boolean')
        self.record = None
        self._active_id = None
        self.force = force
        self.run_time = time_string(utc_now() if run_time is None else run_time)
        timestamp = datetime.fromisoformat(self.run_time.replace('Z', '+00:00'))
        self.path = (Path(path) / timestamp.strftime(file_name)).absolute()
        if self.path.suffix != '.json':
            raise ValueError('RunReport requires a .json file name')
        self.variables = dict(variables or {})
        self.environment = (environment,) if isinstance(environment, str) else tuple(environment)

    # method to read the save report (for algorithm that use report)
    def read(self):
        """Return the saved report, or None before the first attempt."""
        try:
            return read_report(self.path)
        except FileNotFoundError:
            return None

    def open(self, input_files=()):
        """Check application inputs and return True only for a newly claimed execution."""
        with _report_lock(self.path):
            if self._active_id is not None:
                raise RuntimeError('This instance already has an open report')
            previous = self.read()
            if previous and (previous['execution'] == 'running' or
                             (previous['execution'] == 'done' and not self.force)):
                self.record = previous
                return False

            inputs = _paths(input_files)
            missing = _missing(inputs)
            record = {
                'execution_id': uuid4().hex,
                'run_time': self.run_time,
                'execution': 'input_not_available' if missing else 'running',
                'input_files': inputs,
                'output_files': [],
                'missing_files': missing,
                'variables': self.variables,
                'environment': {key: os.environ.get(key) for key in self.environment},
                'updated_at': time_string(utc_now()),
            }
            _validate_report(record)
            write_status(self.path, record)
            self.record = record
            if not missing:
                self._active_id = record['execution_id']
            return not missing

    def close(self, output_files=(), *, error=None):
        """Check outputs and save the final state of this instance's open execution."""
        with _report_lock(self.path):
            if self._active_id is None:
                raise RuntimeError('No open execution to close')
            record = self.read()
            if (not record or record['execution'] != 'running' or
                    record.get('execution_id') != self._active_id):
                raise RuntimeError('The running report was removed or replaced')

            record['output_files'] = _paths(output_files)
            if error is not None:
                record.update(execution='failed', error=type(error).__name__)
            else:
                missing = _missing(record['output_files'])
                record.update(execution='output_not_available' if missing else 'done',
                              missing_files=missing)
                record['variables'] = self.variables
                record['environment'] = {key: os.environ.get(key) for key in self.environment}
            record['updated_at'] = time_string(utc_now())
            write_status(self.path, record)
            self._active_id = None
            self.record = record
            return record

    def run(self, procedure, *args, **kwargs):
        """Run a procedure between open and close, propagating its exceptions."""
        if not self.open():
            return self.record
        try:
            procedure(*args, **kwargs)
        except BaseException as exc:
            self.close(error=exc)
            raise
        return self.close()
# ----------------------------------------------------------------------------------------------------------------------
