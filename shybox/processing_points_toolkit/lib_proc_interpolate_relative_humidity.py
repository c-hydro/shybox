"""Filter and interpolate observed relative humidity onto a terrain grid."""

from __future__ import annotations

import pandas as pd
import xarray as xr

from shybox.processing_points_toolkit.lib_proc_interpolate_generic import filter_station_values, interpolate_station_values


def filter_relative_humidity(
        data: pd.DataFrame, value_column: str = 'value', *, no_data_value: float | None = None) -> pd.DataFrame:
    """Keep station rows with numeric relative humidity between 0 and 100 percent."""
    return filter_station_values(data, value_column, no_data_value=no_data_value, minimum=0, maximum=100)


def interpolate_points_relative_humidity(
        data: pd.DataFrame, terrain: xr.DataArray, *, value_column: str = 'value',
        longitude_column: str = 'longitude', latitude_column: str = 'latitude',
        longitude_coord: str = 'longitude', latitude_coord: str = 'latitude',
        variable_name: str = 'relative_humidity', no_data_value: float = -9999.0,
        fill_value: float | None = None, method: str = 'idw', **interpolation_options) -> xr.DataArray:
    """Grid one hour of station humidity in percent, using IDW by default."""
    return interpolate_station_values(
        data, terrain, variable_name=variable_name, units='%', minimum=0, maximum=100, value_column=value_column,
        longitude_column=longitude_column, latitude_column=latitude_column, longitude_coord=longitude_coord,
        latitude_coord=latitude_coord, no_data_value=no_data_value, fill_value=fill_value, method=method,
        **interpolation_options,
    )
