#!/usr/bin/python3
"""
SHYBOX - Snow HYdro toolBOX - WORKFLOW CONVERTER POINT TO GRID - WIND SPEED

__date__ = '20261230'
__version__ = '1.2.2'
__author__ =
    'Fabio Delogu (fabio.delogu@cimafoundation.org),
     Andrea Libertino (andrea.libertino@cimafoundation.org)'
__library__ = 'shybox'

General command line:
python workflow/dataset/convert/obs/app_converter_workflow_obs_point2grid_wind_speed_main.py -settings_file workflow/dataset/convert/obs/app_converter_workflow_obs_point2grid_wind_speed.json -time "2026-11-29 13:00"

Example environment from the repository root:
export DOMAIN_NAME=vda TIME_RUN="2026-11-29 13:00" TIME_PERIOD=1
export TIME_START="$TIME_RUN" TIME_END="$TIME_RUN"
export PATH_APP="$PWD" PYTHONPATH="$PWD:$PYTHONPATH"
export PATH_GEO="$PWD/dset/case_study_vda/converter_hmc/geo"
export PATH_SRC="$PWD/dset/case_study_vda/converter_hmc/data/weather_stations"
export PATH_DST="$PWD/exec/maps" PATH_TMP="$PWD/exec/tmp"
export PATH_LOG="$PWD/exec/log" PATH_MONITORING_REPORT="$PWD/exec/report"

# Version history
# 1.2.2 (2026-12-30) Separate the monitoring report path from launcher environment files.
# 1.2.1 (2026-12-29) Resolve the report filename using the effective run hour.
# 1.2.0 (2026-12-28) Integrated run reports with single-source hourly wind speed conversion.
# 1.1.0 (2026-10-08) Updated the workflow for the new orchestrator.
# 1.0.0 (2026-09-01) First beta release of the wind speed converter in SHYBOX.
"""

# ----------------------------------------------------------------------------------------------------------------------
# libraries
import logging
import os
import time
import pandas as pd

from shybox.logging_toolkit.logging_handler import LoggingManager
from shybox.config_toolkit.arguments_handler import ArgumentsManager
from shybox.config_toolkit.config_handler import ConfigManager
from shybox.time_toolkit.time_handler import TimeManager
from shybox.monitoring_toolkit import RunReport

# fx imported in the PROCESSES (will be used in the global variables PROCESSES) --> DO NOT REMOVE
from shybox.processing_points_toolkit.lib_proc_interpolate_generic import exec_mask_grid, exec_set_null
from shybox.processing_points_toolkit.points_to_grid_adapter import exec_interpolate_points_wind_speed

from shybox.orchestrator_toolkit.orchestrator_handler_config import OrchestratorConfig as Orchestrator
from shybox.dataset_toolkit.dataset_handler_local import DataLocal
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# algorithm information
project_name = 'shybox'
alg_name = 'Wind speed point-to-grid conversion'
alg_type = 'Package'
alg_version = '1.2.2'
alg_release = '2026-12-30'
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# script main
def main(view_table: bool = False):

    # ------------------------------------------------------------------------------------------------------------------
    ## CONFIGURATION MANAGEMENT
    # get file settings
    alg_args_obj = ArgumentsManager(
        handlers=['stream'],
        settings_folder=os.path.dirname(os.path.realpath(__file__)))
    args = alg_args_obj.get_options(
        alg_name, with_time=True,
        options={'-f': {'dest': 'force', 'action': 'store_true', 'help': 'Repeat a completed conversion.'}})
    alg_args_file, alg_args_time = args.settings_file, args.time

    # Accept the previous environment name for direct calls with the new settings.
    if 'PATH_MONITORING_REPORT' not in os.environ and 'PATH_REPORT' in os.environ:
        os.environ['PATH_MONITORING_REPORT'] = os.environ['PATH_REPORT']

    # create configuration object
    alg_cfg_obj = ConfigManager.from_source(
        src=alg_args_file,
        root_key="configuration",
        application_key=None
    )

    # get application section
    alg_cfg_application = alg_cfg_obj.get_section(section='application')
    # fill application section
    alg_cfg_application = alg_cfg_obj.fill_obj_from_lut(
        section=alg_cfg_application,
        resolve_time_placeholders=False, time_keys=('time_start', 'time_end', 'time_period'),
        template_keys=('path_time_source', 'file_time_source',
                       'path_time_destination', 'file_time_destination', )
    )
    # view application section
    alg_cfg_obj.view(section=alg_cfg_application, table_name='application [cfg info]', table_print=True)

    # get monitoring section
    alg_cfg_monitoring = alg_cfg_obj.get_section(section='monitoring', update_by_lut=False) or {}
    # Apply the command-line run hour to the report as well.
    if alg_args_time is not None:
        report_time = pd.Timestamp(alg_args_time)
        alg_cfg_obj.update_lut_using_extra_tags(
            extra_tags={'time_report': report_time, 'file_time_report': report_time}, overwrite=True)
    # fill monitoring section
    alg_cfg_monitoring = alg_cfg_obj.fill_obj_from_lut(
        section=alg_cfg_monitoring,
        resolve_time_placeholders=False, time_keys=('time_report', 'file_time_report'),
    )
    # get monitoring options
    alg_opts_monitoring = alg_cfg_monitoring.get('report')

    # view monitoring section
    alg_cfg_obj.view(section=alg_cfg_monitoring, table_name='monitoring', table_print=True)

    # get workflow section
    alg_cfg_workflow = alg_cfg_obj.get_section(section='workflow')
    # view workflow section
    alg_cfg_obj.view(section=alg_cfg_workflow, table_name='workflow', table_print=True)
    # ------------------------------------------------------------------------------------------------------------------

    # ------------------------------------------------------------------------------------------------------------------
    ## LOGGING MANAGEMENT
    # get application logging
    alg_app_log = alg_cfg_obj.get_section(section='log', convert_none_to_nan=False)
    # fill application logging defaults
    alg_app_log = alg_cfg_obj.fill_section_by_default(
        alg_app_log,
        {'file_name': 'converter_point2grid_wind_speed.txt'}, fill_method='method-by_tmp')
    # view application logging
    alg_cfg_obj.view(section=alg_app_log, table_name='application [cfg application logging]', table_print=view_table)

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
        name="shybox_algorithm_converter_hmc_points2grid_wind_speed",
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
    ## TIME MANAGEMENT
    # create time object (time_priority: bounds, run or period)
    if alg_args_time is not None:
        alg_cfg_obj.update_lut_using_extra_tags(extra_tags={'time_run': alg_args_time}, overwrite=True)
    alg_cfg_time = TimeManager.from_config(
        alg_cfg_obj, start_days_before=1,
        time_priority='bounds', time_ref='time_run',
        time_as_string=('time_frequency',), time_as_int=('time_period',))

    # update lut using time tags
    alg_cfg_obj.update_lut_using_extra_tags(extra_tags=alg_cfg_time.as_dict(), overwrite=True)
    # view time object
    alg_cfg_time.view(table_name='time', table_print=view_table)
    # get reference time
    alg_reference_time = alg_cfg_time.time_run
    # ------------------------------------------------------------------------------------------------------------------

    # ------------------------------------------------------------------------------------------------------------------
    ## STATIC DATASETS MANAGEMENT
    # geographical grid
    geo_reference = DataLocal(
        path=alg_cfg_application['static_data']['terrain']['path'],
        data_role='auxiliary',
        file_name=alg_cfg_application['static_data']['terrain']['file_name'],
        file_type='grid_2d', file_format='ascii', file_mode='local',
        file_variable='terrain', file_io='input', file_workflow='GEO',
        variable_template={
            "dims_geo": {"x": "longitude", "y": "latitude"},
            "vars_geo": {"x": "longitude", "y": "latitude"}
        },
        time_signature=None, time_direction=None,
        logger=logging_handle, message=False, tag='geo - grid reference'
    )
    # ------------------------------------------------------------------------------------------------------------------

    # ------------------------------------------------------------------------------------------------------------------
    ## DYNAMIC DATASETS MANAGEMENT
    # source point data handler
    source_data = DataLocal(
        path=alg_cfg_application['dynamic_data_src']['path'],
        file_name=alg_cfg_application['dynamic_data_src']['file_name'],
        data_layout='points', data_mandatory=False, data_role='data',
        file_deps=None,
        file_type='points_2d', file_format='ascii', file_mode='local',
        file_variable='WIND_SPEED_POINTS', file_workflow='WIND_SPEED_WORKFLOW', file_io='input',
        file_args={
            'delimiter': ';', 'time_format': '%Y-%m-%d %H:%M:%S',
            'columns': {
                'value': 'data',
                'longitude': 'longitude', 'latitude': 'latitude', 'altitude': 'altitude',
                'station_id': 'station_id', 'station_name': 'station_name',
                'network': 'network', 'alert_area': 'alert_area',
                'is_heated': 'is_heated', 'is_ott': 'is_ott', 'unit': 'unit',}
        },
        variable_template={
            "dims_data": {"x": "data", "y": "weather_stations"},
            "vars_data": {"WIND_SPEED_VALUE": "wind_speed_value"}
        },
        time_signature='step',
        time_reference=alg_reference_time, time_period=alg_cfg_time.time_period,
        time_freq='h', time_direction='current',
        logger=logging_handle, message=False, tag='source datasets - point values'
    )

    # destination grid data handler
    destination_data = DataLocal(
        path=alg_cfg_application['dynamic_data_dst']['path'],
        file_name=alg_cfg_application['dynamic_data_dst']['file_name'],
        data_layout='grid', data_role='data',
        file_type='grid_2d', file_format='tiff', file_mode='local',
        file_variable='WIND_SPEED_GRID', file_workflow='WIND_SPEED_WORKFLOW', file_io='output',
        variable_template={
            "dims_data": {"longitude": "longitude", "latitude": "latitude", "time": "time"},
            "coord_data": {"longitude": "longitude", "latitude": "latitude"},
            "vars_data": {
                "wind_speed": "wind_speed"
            }
        },
        time_signature='end', time_reference=alg_reference_time,
        time_period=1, time_format='%Y%m%d%H%M', time_direction='current',
        logger=logging_handle, message=False, tag='destination datasets - map'
    )
    # ------------------------------------------------------------------------------------------------------------------

    # ------------------------------------------------------------------------------------------------------------------
    ## ORCHESTRATOR MANAGEMENT
    times = pd.date_range(start=alg_cfg_time.time_start, end=alg_cfg_time.time_end, freq='h')
    if times.empty:
        raise ValueError('The wind speed conversion window is empty.')

    # method to wrap the application
    def wrap():

        # orchestrator settings
        orc_process = Orchestrator.configure(
            data_package_in={'points_wind_speed': source_data},
            data_package_out={'grid_wind_speed': destination_data},
            data_ref={'terrain': geo_reference},
            priority=['WIND_SPEED_WORKFLOW'],
            configuration=alg_cfg_workflow,
            tag_orchestrator='points_to_grid_wind_speed', tag_logger='OrchestratorPoints',
            logger=logging_handle
        )
        orc_process.run(time=times)

    # check report/run execution
    if alg_opts_monitoring and any(tag in alg_opts_monitoring.get('path', '')
                                   for tag in ('{path_monitoring_report}', '{path_report}')):
        logging_handle.warning('The monitoring report path is unset. Running without a conversion report.')
        alg_opts_monitoring = None
    if alg_opts_monitoring is None:
        wrap()
    else:

        # check force flag
        if args.force:
            alg_opts_monitoring['force'] = True

        # initialize report
        report = RunReport(run_time=alg_reference_time, **alg_opts_monitoring)
        # update variable(s)
        report.variables.update(time_start=times[0].isoformat(), time_end=times[-1].isoformat())

        # organize expected inputs
        src_geo = [geo_reference.get_key(alg_reference_time)]
        src_variable = [source_data.get_key(step) for step in times]
        src_datasets = src_geo + src_variable
        # organize expected outputs
        dst_datasets = [destination_data.get_key(step) for step in times]

        # open report
        if report.open(input_files=src_datasets):
            # run application
            try:
                wrap()
            except BaseException as exc:
                report.close(error=exc)
                raise
            # close report
            record = report.close(output_files=dst_datasets)
        else:
            record = report.record
            logging_handle.info('Skipped wind speed conversion (%s)', record['execution'])

        # check execution
        if record['execution'] not in ('done', 'running'):
            logging_handle.error('%s: %s', record['execution'], record['missing_files'])
            return 1
    # ------------------------------------------------------------------------------------------------------------------

    # ------------------------------------------------------------------------------------------------------------------
    ## INFO END
    # info algorithm (end)
    alg_time_elapsed = round(time.time() - start_time, 1)

    logging_handle.info_header(alg_name + ' (Version: ' + alg_version + ' Release_Date: ' + alg_release + ')',
                               blank_before=True)
    logging_handle.info_header('TIME ELAPSED: ' + str(alg_time_elapsed) + ' seconds')
    logging_handle.info_header('... END')
    logging_handle.info_header('Bye, Bye')
    logging_handle.info_header(LoggingManager.rule_line("=", 78))
    # ------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# call script from external library
if __name__ == "__main__":
    raise SystemExit(main(view_table=True))
# ----------------------------------------------------------------------------------------------------------------------
