"""
Library Features:

Name:          lib_proc_interpolate_wind_speed
Author(s):     Fabio Delogu (fabio.delogu@cimafoundation.org)
Date:          '20261229'
Version:       '1.1.0'

# Version history
# 1.1.0 (2026-12-29) Filter wind speed and prepare coordinates locally for NumPy grid output.
# 1.0.0 (2026-12-23) First release of the lib_proc_interpolate_wind_speed library in SHYBOX.
"""
# ----------------------------------------------------------------------------------------------------------------------
# libraries
from __future__ import annotations

import numpy as np
import pandas as pd
import xarray as xr

from shybox.processing_points_toolkit.lib_proc_interpolate_generic import interpolate_points2grid_base
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# method to filter wind speed observations
def filter_wind_speed(
        data: pd.DataFrame, value_column: str = 'value', *, no_data_value: float | None = None,
        maximum: float | None = None) -> pd.DataFrame:
    """Keep valid wind speed observations in m/s and their station metadata."""

    # exclude missing and negative readings and apply the optional upper limit
    values = pd.to_numeric(data[value_column], errors='coerce')
    valid = np.isfinite(values) & values.ge(0)
    if no_data_value is not None:
        valid &= values.ne(no_data_value)
    if maximum is not None:
        valid &= values.le(maximum)

    # preserve station metadata and the original row index
    filtered = data.loc[valid].copy()
    filtered[value_column] = values.loc[valid]
    return filtered
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# method to interpolate wind speed points to grid
def interpolate_points_wind_speed(
        data: pd.DataFrame, terrain: xr.DataArray, *, value_column: str = 'value',
        longitude_column: str = 'longitude', latitude_column: str = 'latitude',
        longitude_coord: str = 'longitude', latitude_coord: str = 'latitude',
        no_data_value: float = -9999.0, fill_value: float | None = None,
        maximum: float | None = None,
        method: str = 'idw', **interpolation_options) -> np.ndarray:
    """Return wind speed in m/s on the unmasked latitude-by-longitude grid."""

    # filter wind speed observations before extracting station coordinates
    points = filter_wind_speed(data, value_column, no_data_value=no_data_value, maximum=maximum)

    # check that the terrain has separate longitude and latitude axes
    longitude = terrain[longitude_coord]
    latitude = terrain[latitude_coord]
    if terrain.ndim != 2 or longitude.ndim != 1 or latitude.ndim != 1 or longitude.dims == latitude.dims:
        raise ValueError('Terrain must have separate one-dimensional longitude and latitude axes.')

    # convert invalid station coordinates to NaN
    point_lons = pd.to_numeric(points[longitude_column], errors='coerce').to_numpy(dtype=float, na_value=np.nan)
    point_lats = pd.to_numeric(points[latitude_column], errors='coerce').to_numpy(dtype=float, na_value=np.nan)

    # build the target grid with latitude along rows and longitude along columns
    grid_lons, grid_lats = np.meshgrid(longitude.values, latitude.values)

    # interpolate station values before the workflow adapter applies the terrain mask
    return interpolate_points2grid_base(
        points[value_column].to_numpy(dtype=float), point_lons, point_lats, grid_lons, grid_lats,
        method=method, fill_value=no_data_value if fill_value is None else fill_value, **interpolation_options,
    )
# ----------------------------------------------------------------------------------------------------------------------
