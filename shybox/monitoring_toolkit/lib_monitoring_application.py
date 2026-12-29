"""Run monitoring examples and manage a bounded process for sampling tests."""

from contextlib import contextmanager, redirect_stdout
import json
import logging
import subprocess
import sys
import time

from shybox.config_toolkit.arguments_handler import ArgumentsManager
from shybox.config_toolkit.config_handler import ConfigManager
from shybox.logging_toolkit.logging_handler import LoggingManager


def run_monitoring_application(name, description, run_application, *, settings_folder, argv=None,
                               default_settings=None, options=None, with_time=False):
    """Use the lifecycle example's configuration, logging and exit conventions."""
    arguments = ArgumentsManager(handlers=['stream'], settings_folder=str(settings_folder))
    args = arguments.get_options(description, argv=argv, default_settings=default_settings,
                                 options=options, with_time=with_time)
    logger = arguments.log
    try:
        settings = ConfigManager.read_json_file(args.settings_file)
        log = ConfigManager.fill_section_by_default(
            settings.get('configuration', settings).get('log'),
            {'file_name': f'{name}.log'}, fill_method='method-by_tmp')
        LoggingManager.setup(
            logger_folder=log['path'], logger_file=log['file_name'],
            handlers=log.get('handlers', ['stream']), force_reconfigure=True,
            logger_format='%(asctime)s %(name)-15s %(levelname)-8s %(message)s',
            level=logging.INFO)
        logger = LoggingManager(name=name, level=logging.INFO, use_arrows=True,
                                arrow_dynamic=True, arrow_tag='algorithm', set_as_current=True)
        logger.info_header(LoggingManager.rule_line('=', 78))
        logger.info_header(description)
        logger.info_header('START ... ', blank_after=True)
        start = time.monotonic()
        result = run_application(settings, args, logger)
    except KeyboardInterrupt:
        logger.warning('Application interrupted.')
        return 130, None
    except Exception:
        logger.exception('Application failed.')
        return 1, None
    logger.info('Application completed successfully.')
    logger.info_header(f'TIME ELAPSED: {time.monotonic() - start:.1f} seconds')
    logger.info_header('... END')
    return 0, result


def run_report(name, description, application, *, settings_folder, argv=None, options=None):
    """Keep stdout available for consumers of the native JSON report."""
    with redirect_stdout(sys.stderr):
        status, result = run_monitoring_application(
            name, description, application, argv=argv, options=options, with_time=True,
            settings_folder=settings_folder, default_settings='app_monitoring_system_example.json')
    if status == 0:
        print(json.dumps(result, indent=2))
    return status


@contextmanager
def test_workload(seconds=10):
    """Yield the exact PID of a temporary 32 MiB workload and reap it on exit."""
    if not 0 < seconds <= 60:
        raise ValueError('Workload duration must be positive and at most 60 seconds.')
    process = subprocess.Popen(
        [sys.executable, '-B', '-m', 'workflow.monitoring.app_monitoring_system_workload',
         '--seconds', str(seconds)], stdout=sys.stderr)
    try:
        yield process.pid
    finally:
        if process.poll() is None:
            process.terminate()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
