#!/usr/bin/python3
"""
SHYBOX - Snow HYdro toolBOX - Rainfall report writer

__date__ = '20261228'
__version__ = '1.0.0'
__author__ =
    'Fabio Delogu (fabio.delogu@cimafoundation.org),
     Andrea Libertino (andrea.libertino@cimafoundation.org)'
__library__ = 'shybox'

General command line:
python -m workflow.monitoring.app_monitoring_report_writer -settings_file workflow/monitoring/app_monitoring_report_example.json

# Version history
# 1.0.0 (2026-12-28) First release of the report writer application in SHYBOX.
"""

# ----------------------------------------------------------------------------------------------------------------------
# libraries
import os
import logging
import time
import json
from datetime import datetime
from pathlib import Path

from shybox.logging_toolkit.logging_handler import LoggingManager
from shybox.config_toolkit.arguments_handler import ArgumentsManager
from shybox.config_toolkit.config_handler import ConfigManager
from shybox.monitoring_toolkit import RunReport
from shybox.monitoring_toolkit.lib_monitoring_common import time_string, utc_now
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# algorithm information
project_name = 'shybox'
alg_name = 'Rainfall report writer'
alg_type = 'Package'
alg_version = '1.0.0'
alg_release = '2026-12-28'
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# example of application
def run_application(settings, args, logger):

    # get options from settings
    config = settings['configuration']
    options = dict(config['monitoring']['report'])
    run_time = time_string(options.pop('run_time', None) or utc_now())
    timestamp = datetime.fromisoformat(run_time.replace('Z', '+00:00'))

    # manage destination
    destination = config.get('destination', {})
    data_folder = Path(destination.get('path', 'data/rainfall'))
    data_name = destination.get('file_name', 'rainfall_mm_%Y%m%d_%H.json')
    destination_file = data_folder / timestamp.strftime(data_name)

    # The report tracks the application files separately from its own JSON file.
    if args.force:
        options['force'] = True

    # initialize the report
    report = RunReport(
        path=options.pop('path'),
        file_name=options.pop('file_name', 'report_%Y%m%d_%H.json'),
        run_time=run_time,
        **options,
    )
    if destination_file.resolve() in (report.path.resolve(), Path(args.settings_file).resolve()):
        raise ValueError('The rainfall destination must differ from the report and settings files.')

    # open the report
    # The settings file supplies the rainfall samples for this example.
    if report.open(input_files=[args.settings_file]):
        try:
            # Run the application and collect its results.
            samples = [value * 10 for value in config['rainfall_cm']]
            destination_file.parent.mkdir(parents=True, exist_ok=True)
            destination_file.write_text(json.dumps(samples, allow_nan=False) + '\n', encoding='utf-8')
            logger.info('Wrote rainfall samples to %s', destination_file)
        except BaseException as exc:
            report.close(error=exc)
            raise
        # Check destination files and save the final report.
        record = report.close(output_files=[destination_file])
    else:
        record = report.record
        logger.info('Skipped rainfall conversion (%s)', record['execution'])

    logger.info('Report %s (%s)', report.path, record['execution'])

    if record['execution'] not in ('done', 'running'):
        raise RuntimeError(f"Missing files: {record['missing_files']}")
    return record
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# script main
def main(argv=None, *, view_table: bool = False):

    # ------------------------------------------------------------------------------------------------------------------
    ## CONFIGURATION MANAGEMENT
    # get file settings
    alg_args_obj = ArgumentsManager(handlers=['stream'], settings_folder=os.path.dirname(os.path.realpath(__file__)))
    args = alg_args_obj.get_options(
        alg_name, argv=argv, with_time=True,
        default_settings='app_monitoring_report_example.json',
        options={'-f': {'dest': 'force', 'action': 'store_true',
                        'help': 'Repeat a completed run without overriding a running procedure.'}})
    alg_args_file, alg_args_time = args.settings_file, args.time

    # get configuration settings
    settings = ConfigManager.read_json_file(alg_args_file)
    config = settings['configuration']
    # support the original report settings without configuration metadata
    config.setdefault('priority', {'reference': 'environment', 'other': 'user'})
    config.setdefault('flags', {})
    config.setdefault('variables', {'lut': {'environment': {}, 'user': {}}, 'format': {}, 'template': {}})
    alg_cfg_obj = ConfigManager.from_source(src=settings, root_key="configuration",
                                           application_key=None, convert_none_to_nan=False)
    # ------------------------------------------------------------------------------------------------------------------

    # ------------------------------------------------------------------------------------------------------------------
    ## MONITORING MANAGEMENT
    alg_app_monitoring = alg_cfg_obj.get_section("monitoring", raise_if_missing=True,
                                                 warning_not_filled_by_lut=False)
    if alg_args_time is not None:
        alg_app_monitoring['report']['run_time'] = alg_args_time
    config['monitoring'] = alg_app_monitoring
    if 'destination' in config:
        config['destination'] = alg_cfg_obj.get_section('destination', warning_not_filled_by_lut=False)
    # view monitoring section
    alg_cfg_obj.view(section=alg_app_monitoring, table_name='application [cfg application monitoring]', table_print=view_table)
    # ------------------------------------------------------------------------------------------------------------------

    # ------------------------------------------------------------------------------------------------------------------
    ## LOGGING MANAGEMENT
    # get application logging
    alg_app_log = alg_cfg_obj.get_section("log", root_key=None)
    # define application logging (by default some information are not defined)
    alg_app_log = alg_cfg_obj.fill_section_by_default(
        alg_app_log, {'file_name': 'app_monitoring_report_writer.log'}, fill_method='method-by_tmp',)

    # view application logging
    alg_cfg_obj.view(section=alg_app_log, table_name='application [cfg application logging]',
                     table_print=view_table)

    # set logging instance
    LoggingManager.setup(
        logger_folder=alg_app_log['path'], logger_file=alg_app_log['file_name'],
        logger_format="%(asctime)s %(name)-15s %(levelname)-8s %(message)-80s %(filename)-20s:[%(lineno)-6s - %(funcName)-20s()]",
        handlers=alg_app_log.get('handlers', ['stream']),
        force_reconfigure=True,
        arrow_base_len=3, arrow_prefix='-', arrow_suffix='>',
        warning_dynamic=False, error_dynamic=False, warning_fixed_prefix="===> ", error_fixed_prefix="===> ",
        level=10
    )

    # define logging instance
    logging_handle = LoggingManager(
        name="report_writer",
        level=logging.INFO, use_arrows=True, arrow_dynamic=True, arrow_tag="algorithm",
        set_as_current=True)
    # ------------------------------------------------------------------------------------------------------------------

    # ------------------------------------------------------------------------------------------------------------------
    ## INFO START
    # info algorithm (start)
    logging_handle.info_header(LoggingManager.rule_line("=", 78))
    logging_handle.info_header(alg_name + ' (Version: ' + alg_version + ' Release_Date: ' + alg_release + ')')
    logging_handle.info_header('START ... ', blank_after=True)

    # time algorithm
    start_time = time.time()
    # ------------------------------------------------------------------------------------------------------------------

    # ------------------------------------------------------------------------------------------------------------------
    # execute the report application
    try:
        run_application(settings, args, logging_handle)
    except KeyboardInterrupt:
        logging_handle.warning('Application interrupted.')
        return 130
    except Exception:
        logging_handle.exception('Application failed.')
        return 1
    else:
        logging_handle.info('Application completed successfully.')

        ## INFO END
        # info algorithm (end)
        alg_time_elapsed = round(time.time() - start_time, 1)

        logging_handle.info_header(alg_name + ' (Version: ' + alg_version + ' Release_Date: ' + alg_release + ')',
                                   blank_before=True)
        logging_handle.info_header('TIME ELAPSED: ' + str(alg_time_elapsed) + ' seconds')
        logging_handle.info_header('... END')
        logging_handle.info_header('Bye, Bye')
        logging_handle.info_header(LoggingManager.rule_line("=", 78))

        return 0
    # ------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# call script from external library
if __name__ == '__main__':
    raise SystemExit(main(view_table=True))
# ----------------------------------------------------------------------------------------------------------------------
