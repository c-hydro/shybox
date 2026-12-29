#!/usr/bin/python3
"""
SHYBOX - Snow HYdro toolBOX - Memory allocation and monitoring example

__date__ = '20261228'
__version__ = '1.0.1'
__author__ =
    'Fabio Delogu (fabio.delogu@cimafoundation.org),
     Andrea Libertino (andrea.libertino@cimafoundation.org)'
__library__ = 'shybox'

General command line:
python -m workflow.monitoring.app_monitoring_memory_workload -settings_file workflow/monitoring/app_monitoring_memory_workload.json

# Version history
# 1.0.1 (2026-12-28) Aligned the application header with the SHYBOX template.
# 1.0.0 (2026-12-23) First release of the memory workload in SHYBOX.
"""

# ----------------------------------------------------------------------------------------------------------------------
# libraries
import math
import os
from pathlib import Path
import time

from shybox.monitoring_toolkit.lib_monitoring_application import run_monitoring_application
from shybox.monitoring_toolkit.lib_monitoring_common import monitoring_section
from shybox.monitoring_toolkit.lib_monitoring_resources import MonitoringMemoryManager, plot_memory_history
from workflow.monitoring.app_monitoring_system_workload import memory_buffer
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# algorithm information
project_name = 'shybox'
alg_name = 'Memory allocation and monitoring example'
alg_type = 'Package'
alg_version = '1.0.1'
alg_release = '2026-12-28'
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# example of application
def run_application(settings, args, logger):

    # ------------------------------------------------------------------------------------------------------------------
    ## CONFIGURATION MANAGEMENT
    # use the exact PID so concurrent applications are excluded
    config = monitoring_section(settings, 'memory_workload')
    memory_mib = args.memory_mib if args.memory_mib is not None else config['memory_mib']
    seconds = args.seconds if args.seconds is not None else config['hold_seconds']
    interval = config['interval_seconds']
    if not math.isfinite(seconds) or not 0 < seconds <= 3600:
        raise ValueError('Hold duration must be positive and at most 3600 seconds.')
    if not math.isfinite(interval) or interval < 0.1:
        raise ValueError('Sampling interval must be at least 0.1 seconds.')

    folder = Path(args.settings_file).resolve().parent / config['output']['folder_name']
    pid = os.getpid()
    monitor = MonitoringMemoryManager({
        'processes': {'memory_workload': {'pid': pid, 'include_children': False}},
        'interval_seconds': interval,
        'output': {'folder_name': str(folder.resolve())},
    })

    # ------------------------------------------------------------------------------------------------------------------
    ## MONITORING MANAGEMENT
    # record the same process before allocation, during the hold and after release
    def record(phase):
        snapshot = monitor.sample()
        path = monitor.write(snapshot)
        target = snapshot['targets'][0]
        logger.info('%s | PID %s | RSS %.1f MiB', phase, pid, target['rss_mib'])
        return path

    record('Baseline')
    with memory_buffer(memory_mib):
        logger.info('Holding %s MiB for %s seconds.', memory_mib, seconds)
        deadline = time.monotonic() + seconds
        while True:
            record('Allocated')
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            time.sleep(min(interval, remaining))
    csv_file = record('Released')

    # ------------------------------------------------------------------------------------------------------------------
    ## REPORT MANAGEMENT
    logger.info('Memory history: %s', csv_file)
    if config.get('plot', True):
        logger.info('Memory chart: %s', plot_memory_history(csv_file, monitor.folder / 'memory.png'))
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# script main
def main(argv=None):

    # ------------------------------------------------------------------------------------------------------------------
    ## CONFIGURATION MANAGEMENT
    # allow short tests without editing the shared example settings
    status, _ = run_monitoring_application(
        'app_monitoring_memory_workload', alg_name, run_application,
        settings_folder=Path(__file__).parent, argv=argv,
        default_settings='app_monitoring_memory_workload.json',
        options={
            '--memory-mib': dict(type=int, help='Buffer size in MiB (1 to 4096).'),
            '--seconds': dict(type=float, help='Hold duration in seconds (up to 3600).'),
        })
    return status
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# call script from external library
if __name__ == '__main__':
    raise SystemExit(main())
# ----------------------------------------------------------------------------------------------------------------------
