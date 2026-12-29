"""Sample process RSS and host RAM into bounded snapshots and daily CSV files."""
import csv
from copy import deepcopy
import math
import os
from pathlib import Path
import socket
import tempfile
import time

from .lib_monitoring_common import monitoring_section, time_string, utc_now, write_status


def load_memory_config(file_name, *, settings=None):
    path = Path(file_name).resolve()
    if settings is None:
        from shybox.config_toolkit.config_handler import ConfigManager
        settings = ConfigManager.read_json_file(path)
    cfg = deepcopy(monitoring_section(settings, 'memory_monitoring'))
    if not isinstance(cfg, dict) or not isinstance(cfg.get('processes'), dict) or not cfg['processes']:
        raise ValueError('memory_monitoring.processes must declare at least one process.')
    interval = cfg.setdefault('interval_seconds', 5)
    if not isinstance(interval, (int, float)) or not math.isfinite(interval) or interval <= 0:
        raise ValueError('interval_seconds must be positive.')
    for label, spec in cfg['processes'].items():
        if not isinstance(spec, dict) or sum(key in spec for key in ('pid', 'name', 'cmdline_contains')) != 1:
            raise ValueError(f'{label}: select exactly one of pid, name or cmdline_contains.')
        if 'pid' in spec and (type(spec['pid']) is not int or spec['pid'] <= 0):
            raise ValueError(f'{label}: pid must be a positive integer.')
        for key in ('name', 'cmdline_contains'):
            if key in spec and (not isinstance(spec[key], str) or not spec[key].strip()):
                raise ValueError(f'{label}: {key} must be a nonempty string.')
        warning, critical = spec.get('warning_rss_mib', 2048), spec.get('critical_rss_mib', 4096)
        if not 0 < warning < critical or not all(math.isfinite(value) for value in (warning, critical)):
            raise ValueError(f'{label}: require 0 < warning_rss_mib < critical_rss_mib.')
    output = cfg.setdefault('output', {})
    output['folder_name'] = str((path.parent / Path(output.get('folder_name', '../../exec/monitoring_ram')).expanduser()).resolve())
    return cfg


class MonitoringMemoryManager:
    """Name matches are exact; cmdline matches are case-sensitive substrings.

    Child RSS is summed once per target. Shared pages can be counted by more
    than one process; summed RSS is not unique physical-memory consumption.
    """
    def __init__(self, config):
        try:
            import psutil
        except ImportError as exc:
            raise ImportError('Process RAM monitoring requires psutil; install shybox[monitoring].') from exc
        self.psutil = psutil
        self.config = config
        self.folder = Path(config['output']['folder_name'])
        self.peaks = {}
        self.cpu_peaks = {}
        self.pid_births = {}
        self._cpu_processes = {}

    def sample(self):
        psutil = self.psutil
        vm = psutil.virtual_memory()
        snapshot = {'schema_version': 1, 'resource': 'memory', 'generated_at': time_string(utc_now()),
                    'host': {'name': socket.gethostname(), 'cpu_used_percent': psutil.cpu_percent(interval=None)},
                    'targets': []}
        snapshot['host'].update({'memory_total_mib': vm.total / 2**20,
                             'memory_available_mib': vm.available / 2**20,
                             'memory_used_mib': (vm.total - vm.available) / 2**20,
                             'memory_used_percent': 100 * (vm.total - vm.available) / vm.total})
        for label, spec in self.config['processes'].items():
            roots, errors = [], []
            if 'pid' in spec:
                try:
                    process = psutil.Process(spec['pid'])
                    birth = process.create_time()
                    self.pid_births.setdefault(label, birth)
                    if birth == self.pid_births[label]:
                        roots.append(process)
                except psutil.NoSuchProcess:
                    pass
                except psutil.AccessDenied:
                    errors.append('Access denied to target PID.')
            else:
                for process in psutil.process_iter(['pid', 'name']):
                    if process.pid == os.getpid():
                        continue
                    try:
                        matches = (process.info['name'] == spec['name']) if 'name' in spec else (
                            spec['cmdline_contains'] in ' '.join(process.cmdline()))
                        if matches:
                            roots.append(process)
                    except psutil.NoSuchProcess:
                        continue
                    except psutil.AccessDenied:
                        # Unrelated inaccessible processes cannot establish a match.
                        continue
            processes = {process.pid: process for process in roots}
            if spec.get('include_children', False):
                for process in roots:
                    try:
                        processes.update({child.pid: child for child in process.children(recursive=True)})
                    except psutil.NoSuchProcess:
                        pass
                    except psutil.AccessDenied:
                        errors.append(f'Access denied to children of PID {process.pid}.')
            rss, vms, cpu, sampled = 0, 0, 0.0, []
            for process in processes.values():
                try:
                    with process.oneshot():
                        if process.status() == psutil.STATUS_ZOMBIE:
                            continue
                        memory = process.memory_info()
                        birth = process.create_time()
                        cpu_process = self._cpu_processes.get(process.pid)
                        if cpu_process is None or cpu_process[0] != birth:
                            cpu_process = (birth, psutil.Process(process.pid))
                            self._cpu_processes[process.pid] = cpu_process
                        cpu_value = cpu_process[1].cpu_percent(interval=None)
                        sampled.append({'pid': process.pid, 'name': process.name(),
                                        'cpu_percent': cpu_value})
                        rss += memory.rss; vms += memory.vms; cpu += cpu_value
                except psutil.NoSuchProcess:
                    continue
                except psutil.AccessDenied:
                    errors.append(f'Access denied to memory of PID {process.pid}.')
            rss_mib = rss / 2**20 if sampled else None
            if rss_mib is not None:
                self.peaks[label] = max(self.peaks.get(label, 0), rss_mib)
            cpu_percent = cpu if sampled else None
            if cpu_percent is not None:
                self.cpu_peaks[label] = max(self.cpu_peaks.get(label, 0), cpu_percent)
            warning, critical = spec.get('warning_rss_mib', 2048), spec.get('critical_rss_mib', 4096)
            level = 'unknown' if rss_mib is None else 'critical' if rss_mib >= critical else 'warning' if rss_mib >= warning else 'normal'
            snapshot['targets'].append({'label': label, 'status': 'partial' if sampled and errors else 'running' if sampled else 'unavailable' if errors else 'missing',
                                        'cpu_percent': cpu_percent,
                                        'peak_cpu_percent': self.cpu_peaks.get(label),
                                        'rss_mib': rss_mib, 'vms_mib': vms / 2**20 if sampled else None,
                                        'peak_rss_mib': self.peaks.get(label), 'level': level,
                                        'process_count': len(sampled), 'processes': sampled, 'errors': errors})
        # Preserve the snapshot key used by Hydrapp and accept legacy settings.
        system = self.config.get('system', self.config.get('ruler', {}))
        if system.get('enabled', False):
            from .lib_monitoring_system_adapter import collect_ruler_report
            snapshot['ruler'] = collect_ruler_report(snapshot, disk_paths=system.get('disk_paths'),
                                                    process_memory_type=system.get('process_memory_type', 'partial'))
        return snapshot

    def write(self, snapshot):
        self.folder.mkdir(parents=True, exist_ok=True)
        write_status(self.folder / 'memory.latest.json', snapshot)
        date = snapshot['generated_at'][:10]
        path = self.folder / f'memory_{date}.csv'
        fields = ['timestamp', 'label', 'status', 'cpu_percent', 'peak_cpu_percent',
                  'rss_mib', 'vms_mib', 'peak_rss_mib', 'level', 'process_count', 'pids',
                  'host_cpu_used_percent', 'host_used_mib', 'host_total_mib', 'host_used_percent']
        if path.exists():
            with path.open('r', encoding='utf-8', newline='') as stream:
                reader = csv.DictReader(stream)
                old_fields = reader.fieldnames or []
                old_rows = list(reader) if old_fields != fields else None
            if old_rows is not None:
                with tempfile.NamedTemporaryFile(mode='w', encoding='utf-8', newline='',
                                                 dir=self.folder, delete=False) as stream:
                    temporary = Path(stream.name)
                    writer = csv.DictWriter(stream, fieldnames=fields, extrasaction='ignore')
                    writer.writeheader()
                    writer.writerows(old_rows)
                os.replace(temporary, path)
        new_file = not path.exists() or path.stat().st_size == 0
        with path.open('a', encoding='utf-8', newline='') as stream:
            writer = csv.DictWriter(stream, fieldnames=fields)
            if new_file:
                writer.writeheader()
            for target in snapshot['targets']:
                writer.writerow({'timestamp': snapshot['generated_at'], **{key: target[key] for key in fields if key in target},
                                 'pids': ','.join(str(process['pid']) for process in target['processes']),
                                 'host_cpu_used_percent': snapshot['host']['cpu_used_percent'],
                                 'host_used_mib': snapshot['host']['memory_used_mib'],
                                 'host_total_mib': snapshot['host']['memory_total_mib'],
                                 'host_used_percent': snapshot['host']['memory_used_percent']})
        return path

    def run(self, *, samples=0):
        if samples < 0:
            raise ValueError('samples must be nonnegative; zero means continuous monitoring.')
        count = 0
        try:
            while samples == 0 or count < samples:
                snapshot = self.sample()
                self.write(snapshot)
                count += 1
                if samples == 0 or count < samples:
                    time.sleep(self.config['interval_seconds'])
        except KeyboardInterrupt:
            pass
        return count
