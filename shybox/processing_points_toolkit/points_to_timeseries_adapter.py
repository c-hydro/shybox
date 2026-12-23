"""
Library Features:

Name:          points_to_timeseries_adapter
Author(s):     Fabio Delogu (fabio.delogu@cimafoundation.org)
Date:          '20261016'
Version:       '1.3.0'
"""
# ----------------------------------------------------------------------------------------------------------------------
# libraries
from shybox.processing_points_toolkit.lib_proc_join import join_points_to_time_series

# common decorators
from shybox import with_logger, as_process
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# helper to execute join points to time-series
@as_process(input_type='dict',
            input_adapter={
                'data': [
                    {'method': 'adapter_variables_to_group', 'kwargs': {}},
                    {'method': 'dict_to_fx', 'kwargs': {}},
                ]
            },
            args_adapter=None,
            output_adapter=None,
            output_type='pandas')
@with_logger(var_name='logger_stream')
def exec_join_points_to_time_series(data, ref, **kwargs):

    # info method start
    logger_stream.info_up('Join points to time series ... ')

    # call method
    time_series = join_points_to_time_series(data=data, ref=ref, **kwargs)

    # info method end
    logger_stream.info_down('Join points to time series ... DONE')

    return time_series
# ----------------------------------------------------------------------------------------------------------------------
