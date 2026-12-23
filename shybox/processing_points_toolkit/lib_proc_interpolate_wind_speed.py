"""Grid observed scalar wind speed from station data."""

import pandas as pd
import xarray as xr

from shybox.processing_points_toolkit.lib_proc_interpolate_generic import interpolate_station_values


def interpolate_points_wind_speed(
        data: pd.DataFrame, terrain: xr.DataArray, *, variable_name: str = 'wind_speed',
        **interpolation_options) -> xr.DataArray:
    """Interpolate nonnegative wind speeds in m/s using IDW by default."""
    return interpolate_station_values(
        data, terrain, variable_name=variable_name, units='m/s', minimum=0, **interpolation_options,
    )
