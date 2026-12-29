#!/usr/bin/python3
"""
SHYBOX - Snow HYdro toolBOX - System resource monitoring example

__date__ = '20261228'
__version__ = '1.0.1'
__author__ =
    'Fabio Delogu (fabio.delogu@cimafoundation.org),
     Andrea Libertino (andrea.libertino@cimafoundation.org)'
__library__ = 'shybox'

General command line:
python -m workflow.monitoring.app_monitoring_system_example -settings_file workflow/monitoring/app_monitoring_system_example.json

# Version history
# 1.0.1 (2026-12-28) Aligned the application header with the SHYBOX template.
# 1.0.0 (2026-12-23) First release of the system example in SHYBOX.
"""

# ----------------------------------------------------------------------------------------------------------------------
# libraries
from pathlib import Path

from shybox.monitoring_toolkit.lib_monitoring_system_handler import MonitoringSystemManager, load_system_config
from shybox.monitoring_toolkit.lib_monitoring_application import run_report
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# algorithm information
project_name = 'shybox'
alg_name = 'System resource monitoring example'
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

    # ------------------------------------------------------------------------------------------------------------------
    ## MONITORING MANAGEMENT
    # generate the workspace, CSV report and figures for the selected process
    logger.info('Monitoring process selector: %s', config['process']['name'])
    return MonitoringSystemManager(config, report_time=args.time).run()
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# script main
def main(argv=None):

    # ------------------------------------------------------------------------------------------------------------------
    ## CONFIGURATION MANAGEMENT
    # use the shared argument, configuration and logging managers
    return run_report(
        'app_monitoring_system_example', alg_name, run_application,
        settings_folder=Path(__file__).parent, argv=argv)
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# call script from external library
if __name__ == '__main__':
    raise SystemExit(main())
# ----------------------------------------------------------------------------------------------------------------------
