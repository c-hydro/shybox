"""
Library Features:

Name:          points_adapter
Author(s):     Fabio Delogu (fabio.delogu@cimafoundation.org)
Date:          '20261016'
Version:       '1.3.0'
"""
# ----------------------------------------------------------------------------------------------------------------------
# compatibility imports for the original points adapter
from shybox.processing_points_toolkit.lib_proc_interpolate_generic import exec_mask_grid, exec_set_null
from shybox.processing_points_toolkit.points_to_grid_adapter import (
    exec_interpolate_points_air_temperature,
    exec_interpolate_points_hs,
    exec_interpolate_points_incoming_radiation,
    exec_interpolate_points_rain,
    exec_interpolate_points_relative_humidity,
    exec_interpolate_points_wind_speed,
)
from shybox.processing_points_toolkit.points_to_timeseries_adapter import exec_join_points_to_time_series

__all__ = [
    'exec_interpolate_points_air_temperature',
    'exec_interpolate_points_hs',
    'exec_interpolate_points_incoming_radiation',
    'exec_interpolate_points_rain',
    'exec_interpolate_points_relative_humidity',
    'exec_interpolate_points_wind_speed',
    'exec_join_points_to_time_series',
    'exec_mask_grid',
    'exec_set_null',
]
# ----------------------------------------------------------------------------------------------------------------------
