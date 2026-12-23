"""Grid observed incoming radiation from station data."""

import pandas as pd
import xarray as xr

from shybox.processing_points_toolkit.lib_proc_interpolate_generic import interpolate_station_values


def interpolate_points_incoming_radiation(
        data: pd.DataFrame, terrain: xr.DataArray, *, variable_name: str = 'incoming_radiation',
        **interpolation_options) -> xr.DataArray:
    """Interpolate nonnegative incoming radiation in W/m² using IDW by default."""
    return interpolate_station_values(
        data, terrain, variable_name=variable_name, units='W/m²', minimum=0, **interpolation_options,
    )
