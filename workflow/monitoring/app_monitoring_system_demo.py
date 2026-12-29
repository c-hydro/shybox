#!/usr/bin/python3
"""
SHYBOX - Snow HYdro toolBOX - System monitoring demo with a temporary workload

__date__ = '20261228'
__version__ = '1.0.1'
__author__ =
    'Fabio Delogu (fabio.delogu@cimafoundation.org),
     Andrea Libertino (andrea.libertino@cimafoundation.org)'
__library__ = 'shybox'

General command line:
python -m workflow.monitoring.app_monitoring_system_demo --output /tmp/shybox-system-demo

# Version history
# 1.0.1 (2026-12-28) Aligned the application header with the SHYBOX template.
# 1.0.0 (2026-12-23) First release of the system demo in SHYBOX.
"""

# ----------------------------------------------------------------------------------------------------------------------
# libraries
from pathlib import Path

from shybox.monitoring_toolkit.lib_monitoring_system_handler import MonitoringSystemManager, load_system_config
from shybox.monitoring_toolkit.lib_monitoring_application import run_report, test_workload
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# algorithm information
project_name = 'shybox'
alg_name = 'System monitoring demo with a temporary workload'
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
    config = load_system_config(args.settings_file, settings=settings)

    # keep all demo products in the selected output directory
    output = args.output.resolve()
    for key in ('ancillary', 'destination', 'figure'):
        config['report'][key]['folder_name'] = str(output)

    # ------------------------------------------------------------------------------------------------------------------
    ## MONITORING MANAGEMENT
    # stop the temporary workload even if report generation fails
    monitor = MonitoringSystemManager(config, report_time=args.time)
    with test_workload() as pid:
        logger.info('Demo workload PID: %s', pid)
        return monitor.run()
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# script main
def main(argv=None):

    # ------------------------------------------------------------------------------------------------------------------
    ## CONFIGURATION MANAGEMENT
    # use the shared argument, configuration and logging managers
    return run_report(
        'app_monitoring_system_demo', alg_name, run_application,
        settings_folder=Path(__file__).parent, argv=argv,
        options={'--output': dict(type=Path, default=Path('exec/monitoring_system_demo'),
                                  help='Directory for workspaces, CSV and figures.')})
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# call script from external library
if __name__ == '__main__':
    raise SystemExit(main())
# ----------------------------------------------------------------------------------------------------------------------
