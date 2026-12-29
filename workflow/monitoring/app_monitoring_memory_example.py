#!/usr/bin/python3
"""
SHYBOX - Snow HYdro toolBOX - Process and host memory monitoring example

__date__ = '20261228'
__version__ = '1.0.1'
__author__ =
    'Fabio Delogu (fabio.delogu@cimafoundation.org),
     Andrea Libertino (andrea.libertino@cimafoundation.org)'
__library__ = 'shybox'

General command line:
python -m workflow.monitoring.app_monitoring_memory_example -settings_file workflow/monitoring/app_monitoring_memory_example.json --samples 6 --plot

# Version history
# 1.0.1 (2026-12-28) Aligned the application header with the SHYBOX template.
# 1.0.0 (2026-12-23) First release of the memory example in SHYBOX.
"""

# ----------------------------------------------------------------------------------------------------------------------
# libraries
from pathlib import Path

from shybox.monitoring_toolkit.lib_monitoring_common import utc_now
from shybox.monitoring_toolkit.lib_monitoring_resources import (
    MonitoringMemoryManager, load_memory_config, plot_memory_history,
)
from shybox.monitoring_toolkit.lib_monitoring_application import run_monitoring_application
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# algorithm information
project_name = 'shybox'
alg_name = 'Process and host memory monitoring example'
alg_type = 'Package'
alg_version = '1.0.1'
alg_release = '2026-12-28'
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# example of application
def run_application(settings, args, logger):

    # ------------------------------------------------------------------------------------------------------------------
    ## CONFIGURATION MANAGEMENT
    # resolve output paths relative to the settings file
    config = load_memory_config(args.settings_file, settings=settings)

    # an explicit PID overrides the configured process selectors
    if args.pid is not None:
        if args.pid <= 0:
            raise ValueError('--pid must be positive.')
        config['processes'] = {'selected_process': {'pid': args.pid, 'include_children': True}}

    # ------------------------------------------------------------------------------------------------------------------
    ## MONITORING MANAGEMENT
    # collect snapshots and append samples to the daily CSV
    monitor = MonitoringMemoryManager(config)
    count = monitor.run(samples=args.samples)
    logger.info('Collected %s samples in %s', count, monitor.folder)

    # ------------------------------------------------------------------------------------------------------------------
    ## REPORT MANAGEMENT
    # draw the history only when the collector wrote samples
    if args.plot and count:
        csv_file = monitor.folder / f'memory_{utc_now().date().isoformat()}.csv'
        if csv_file.exists():
            figure = plot_memory_history(csv_file, monitor.folder / 'memory.png')
            logger.info('Memory chart: %s', figure)
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# script main
def main(argv=None):

    # ------------------------------------------------------------------------------------------------------------------
    ## CONFIGURATION MANAGEMENT
    # use the shared argument, configuration and logging managers
    status, _ = run_monitoring_application(
        'app_monitoring_memory_example', alg_name, run_application,
        settings_folder=Path(__file__).parent, argv=argv,
        options={
            '--samples': dict(type=int, default=0, help='Number of samples. Zero runs until Ctrl+C.'),
            '--pid': dict(type=int, help='Replace configured selectors with this PID and its children.'),
            '--plot': dict(action='store_true', help='Write a RAM history PNG after sampling.'),
        })
    return status
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# call script from external library
if __name__ == '__main__':
    raise SystemExit(main())
# ----------------------------------------------------------------------------------------------------------------------
