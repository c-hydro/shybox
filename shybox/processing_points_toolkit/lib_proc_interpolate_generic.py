"""
Library Features:

Name:          lib_proc_interpolate_generic
Author(s):     Fabio Delogu (fabio.delogu@cimafoundation.org)
Date:          '20260928'
Version:       '1.1.0'
"""

# ----------------------------------------------------------------------------------------------------------------------
# libraries
from __future__ import annotations
from collections.abc import Mapping

import numpy as np
import pandas as pd
import xarray as xr

from pyresample import geometry
from pyresample import kd_tree
from rasterio.crs import CRS
from rasterio.transform import guard_transform

from shybox.geo_toolkit.lib_geo_coords import crs_from_coordinates, transform_from_coordinates
from shybox.logging_toolkit.lib_logging_utils import with_logger
from shybox.orchestrator_toolkit.lib_orchestrator_utils_processes import as_process
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# method to join time series by registry
@with_logger(var_name='logger_stream')
def interpolate_points2grid_base(
        point_values: np.ndarray, point_lons: np.ndarray, point_lats: np.ndarray,
        grid_lons: np.ndarray, grid_lats: np.ndarray,
        method: str = "idw",
        radius_of_influence: float = 50000.0, neighbours: int = 8,
        sigma: float = 25000.0, power: float = 2.0, epsilon: float = 0.0,
        fill_value: float = np.nan, nprocs: int = 1,
        **kwargs) -> np.ndarray:

    """
    Interpolate scattered point data to a geographical grid using pyresample.

    Parameters
    ----------
    point_values : np.ndarray
        Point values, shape (n_points,).

    point_lons : np.ndarray
        Point longitudes, shape (n_points,).

    point_lats : np.ndarray
        Point latitudes, shape (n_points,).

    grid_lons : np.ndarray
        Grid longitudes, shape (ny, nx).

    grid_lats : np.ndarray
        Grid latitudes, shape (ny, nx).

    method : str
        Interpolation method:
            - "nearest"
            - "idw"
            - "gauss"

    radius_of_influence : float
        Maximum search distance in meters.

    neighbours : int
        Maximum number of neighbours used for interpolation.

    sigma : float
        Gaussian sigma in meters.

    power : float
        IDW exponent.

    epsilon : float
        Allowed uncertainty in KD-tree search, in meters.

    fill_value : float
        Value assigned where interpolation is not possible.

    nprocs : int
        Number of processes used by pyresample.

    Returns
    -------
    np.ndarray
        Interpolated grid, shape equal to grid_lons/grid_lats.
    """

    # define inputs to numpy arrays
    point_values = np.asarray(point_values, dtype=float).ravel()
    point_lons = np.asarray(point_lons, dtype=float).ravel()
    point_lats = np.asarray(point_lats, dtype=float).ravel()

    # define grid lons and latts
    grid_lons = np.asarray(grid_lons, dtype=float)
    grid_lats = np.asarray(grid_lats, dtype=float)

    # Check point dimensions
    if not (point_values.size == point_lons.size == point_lats.size):
        raise RuntimeError("Point values, longitude and latitude arrays must have the same number of elements.")
    # check output grid
    if grid_lons.shape != grid_lats.shape:
        raise RuntimeError("Grid longitude and latitude arrays must have the same shape.")

    # Remove invalid source points
    valid_points = (np.isfinite(point_values) & np.isfinite(point_lons) & np.isfinite(point_lats))
    # fitler valid points, longitudes and latitudes
    point_values = point_values[valid_points]
    point_lons = point_lons[valid_points]
    point_lats = point_lats[valid_points]

    # check points availability
    if point_values.size == 0:
        return np.full(grid_lons.shape, fill_value, dtype=float,)

    # Normalize interpolation method
    method = str(method).lower().strip()
    # method aliases
    method_aliases = {
        "nn": "nearest", "nearest_neighbour": "nearest", "nearest_neighbor": "nearest",
        "gaussian": "gauss",
        "inverse_distance": "idw", "inverse_distance_weighting": "idw",
    }

    method_selected = method_aliases.get(method, method)
    methods_supported = ["nearest", "idw", "gauss",]

    if method_selected not in methods_supported:
        raise ValueError(
            f'Interpolation method "{method_selected}" is not supported. Available methods: {methods_supported}')

    # Point geometry observations are represented as a SwathDefinition.
    source_geometry = geometry.SwathDefinition(lons=point_lons, lats=point_lats,)
    # target geometry grid is also represented by its geographical coordinates
    target_geometry = geometry.SwathDefinition(lons=grid_lons, lats=grid_lats,)

    # (1) Nearest-neighbours interpolation
    if method == "nearest":

        grid_values = kd_tree.resample_nearest(
            source_geo_def=source_geometry, data=point_values, target_geo_def=target_geometry,
            radius_of_influence=radius_of_influence, epsilon=epsilon,
            fill_value=fill_value, nprocs=nprocs,
        )

    # (2) Gaussian interpolation
    elif method == "gauss":

        grid_values = kd_tree.resample_gauss(
            source_geo_def=source_geometry, data=point_values, target_geo_def=target_geometry,
            radius_of_influence=radius_of_influence, sigmas=sigma, neighbours=neighbours, epsilon=epsilon,
            fill_value=fill_value, nprocs=nprocs,
        )

    # (3) Inverse Distance Weighting
    elif method == "idw":

        # avoid division by zero for grid cells located exactly
        # at the same position as an input point
        min_distance = kwargs.get("min_distance", 1.0)

        # compute idw weights
        def idw_weights(distance):
            distance = np.asarray(distance, dtype=float,)
            distance = np.maximum(distance, min_distance,)
            return 1.0 / np.power(distance, power,)

        grid_values = kd_tree.resample_custom(
            source_geo_def=source_geometry, data=point_values, target_geo_def=target_geometry,
            radius_of_influence=radius_of_influence, weight_funcs=idw_weights,
            neighbours=neighbours, epsilon=epsilon,
            fill_value=fill_value, nprocs=nprocs,
        )

    # Convert masked output if needed
    if np.ma.isMaskedArray(grid_values):
        grid_values = grid_values.filled(fill_value)

    # convert to float
    grid_values = np.asarray(grid_values,dtype=float,)
    # ensure expected grid shape
    grid_values = grid_values.reshape(grid_lons.shape)

    return grid_values
# ----------------------------------------------------------------------------------------------------------------------


def filter_station_values(data: pd.DataFrame, value_column: str, *, no_data_value: float | None = None,
                          minimum: float | None = None, maximum: float | None = None) -> pd.DataFrame:
    """Keep finite station observations within the configured value bounds."""
    values = pd.to_numeric(data[value_column], errors='coerce')
    valid = np.isfinite(values)
    if no_data_value is not None:
        valid &= values.ne(no_data_value)
    if minimum is not None:
        valid &= values.ge(minimum)
    if maximum is not None:
        valid &= values.le(maximum)

    filtered = data.loc[valid].copy()
    filtered[value_column] = values.loc[valid]
    return filtered


def interpolate_station_values(
        data: pd.DataFrame, terrain: xr.DataArray, *, variable_name: str, units: str,
        minimum: float | None = None, maximum: float | None = None, value_column: str = 'value',
        longitude_column: str = 'longitude', latitude_column: str = 'latitude',
        longitude_coord: str = 'longitude', latitude_coord: str = 'latitude',
        no_data_value: float = -9999.0, fill_value: float | None = None,
        method: str = 'idw', **interpolation_options) -> xr.DataArray:
    """Interpolate one hour of station values to a terrain grid and apply its mask."""
    points = filter_station_values(data, value_column, no_data_value=no_data_value, minimum=minimum, maximum=maximum)
    longitude = terrain[longitude_coord]
    latitude = terrain[latitude_coord]
    if terrain.ndim != 2 or longitude.ndim != 1 or latitude.ndim != 1 or longitude.dims == latitude.dims:
        raise ValueError('Terrain must have separate one-dimensional longitude and latitude axes.')
    terrain = terrain.transpose(latitude.dims[0], longitude.dims[0])
    grid_lons, grid_lats = np.meshgrid(longitude.values, latitude.values)
    fill_value = no_data_value if fill_value is None else fill_value

    values = interpolate_points2grid_base(
        points[value_column].to_numpy(dtype=float),
        pd.to_numeric(points[longitude_column], errors='coerce').to_numpy(dtype=float, na_value=np.nan),
        pd.to_numeric(points[latitude_column], errors='coerce').to_numpy(dtype=float, na_value=np.nan),
        grid_lons, grid_lats, method=method, fill_value=fill_value, **interpolation_options,
    )
    attrs = {name: terrain.attrs[name] for name in ('crs', 'transform') if name in terrain.attrs}
    grid = xr.DataArray(values, dims=terrain.dims, coords=terrain.coords, name=variable_name,
                        attrs={**attrs, 'units': units, 'nodata': fill_value})
    return mask_grid(grid, terrain, fill_value=fill_value)


# ----------------------------------------------------------------------------------------------------------------------
# helper to find the no_data in the grid
def _grid_nodata(data: xr.DataArray):
    for metadata, key in ((data.attrs, 'nodata'), (data.attrs, '_FillValue'), (data.encoding, '_FillValue')):
        value = metadata.get(key)
        if value is not None:
            return value
    return None

# method to mask grid
@as_process(input_type='tiff', output_type='tiff')
def exec_mask_grid(data_raw, ref=None, terrain=None, *, fill_value=np.nan, no_data_value=-9999, ref_value=None, **kwargs):
    """Mask cells where an aligned reference is missing or a boolean mask is false."""
    if data_raw is None:
        return None

    reference = terrain if ref is None else ref
    if isinstance(reference, Mapping):
        reference = reference.get('terrain')
    return mask_grid(data_raw, reference, fill_value=fill_value, no_data_value=no_data_value, ref_value=ref_value)


def mask_grid(data: xr.DataArray, reference: xr.DataArray, *, fill_value=np.nan,
              no_data_value=-9999, ref_value=None) -> xr.DataArray:
    """Apply a reference grid mask to a data array with matching coordinates."""
    if not isinstance(reference, xr.DataArray):
        raise TypeError('Grid masking requires a reference DataArray in ref or terrain.')
    if not set(reference.dims).issubset(data.dims):
        raise ValueError('Reference grid dimensions must match the data grid.')

    data, reference = xr.align(data, reference, join='exact', copy=False)
    if np.issubdtype(reference.dtype, np.bool_):
        return data.where(reference, fill_value)

    valid = np.isfinite(reference)
    for marker in (_grid_nodata(reference), no_data_value, ref_value):
        if marker is not None:
            valid &= reference != marker
    return data.where(valid, fill_value)

# method to set null value
@as_process(input_type='tiff', output_type='tiff')
def exec_set_null(data_raw, ref=None, *, no_data_value=-9999, fill_value=None, **kwargs):
    """Replace missing cells with the requested marker and record it as nodata."""
    if data_raw is None:
        return None

    target = no_data_value if fill_value is None else fill_value
    if target is None:
        target = np.nan
    valid = np.isfinite(data_raw)
    for marker in (_grid_nodata(data_raw), no_data_value):
        if marker is not None:
            valid &= data_raw != marker

    result = data_raw.where(valid, target).assign_attrs(nodata=target)
    if '_FillValue' in result.attrs:
        result.attrs['_FillValue'] = target
    if '_FillValue' in result.encoding:
        result.encoding = {**result.encoding, '_FillValue': target}
    return result

# set geographical transform
def set_transform(data: xr.DataArray, transform=None) -> xr.DataArray:
    """Attach an affine transform, deriving it from pixel centers if needed."""
    if transform is None:
        transform = data.attrs.get('transform')
    if transform is None:
        transform = transform_from_coordinates(data)
    if transform is None:
        raise ValueError('Supply a transform or a DataArray with regular spatial coordinates.')
    return data.assign_attrs(transform=guard_transform(transform))

# set geographical crs
def set_crs(data: xr.DataArray, crs=None) -> xr.DataArray:
    """Attach a CRS supplied by the caller or resolved from the array metadata."""
    if crs is None:
        crs = data.attrs.get('crs')
    if crs is None:
        crs = crs_from_coordinates(data)
    if crs is None:
        raise ValueError('Supply a CRS or a DataArray with CRS metadata.')
    return data.assign_attrs(crs=CRS.from_user_input(crs))
# ----------------------------------------------------------------------------------------------------------------------
