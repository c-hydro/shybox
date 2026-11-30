"""
Library Features:

Name:          points_adapter
Author(s):     Fabio Delogu (fabio.delogu@cimafoundation.org)
Date:          '20261016'
Version:       '1.3.0'
"""
# ----------------------------------------------------------------------------------------------------------------------
# libraries
import numpy as np
import pandas as pd
import xarray as xr

from typing import Union

from shybox.io_toolkit.lib_io_utils import create_darray
from shybox.processing_points_toolkit.lib_proc_join import join_points_to_time_series
from shybox.processing_points_toolkit.lib_proc_interpolate_generic import interpolate_points2grid_base
from shybox.processing_points_toolkit.lib_proc_interpolate_hs import interp_hsnow

from shybox.generic_toolkit.lib_utils_debug import plot_data

# common decorators
from shybox import with_logger, deprecated, as_process
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# helper to interpolate data
@as_process(input_type='pandas', input_adapter=None,
            args_adapter=None, output_adapter=None, output_type='xarray')
@with_logger(var_name='logger_stream')
def exec_interpolate_points_rain(
        data: pd.DataFrame, grid: xr.DataArray,
        debug_data: bool = False, debug_results: bool = False,
        **kwargs):

    # info method start
    logger_stream.info_up('Interpolate rain points to grid ... ')

    # check observed points
    if data is None:
        logger_stream.error("Observed points are not defined. Interpolation cannot proceed.")
        raise ValueError("Observed points are None. Check your workflow configuration.")
    if not isinstance(data, pd.DataFrame):
        logger_stream.error("Observed points format is not expected. Interpolation cannot proceed.")
        raise TypeError(f"Observed points must be a pandas DataFrame. Got {type(points_hs).__name__}.")
    # check if points are empty
    if data.empty:
        logger_stream.warning("Observed points DataFrame is empty. Interpolation skipped.")
        logger_stream.info_down('Interpolate hs points to grid ... SKIPPED')
        return None

    # info input points
    logger_stream.info_status(f'Points | N: {len(data)} | Columns: {list(data.columns)}')
    logger_stream.info_status(f'BBox | [{data["lon"].min():.4f}, {data["lat"].min():.4f}, '
                              f'{data["lon"].max():.4f}, {data["lat"].max():.4f}]')
    logger_stream.info_status(f'Values | [{data["value"].min():.4f}, {data["value"].max():.4f}]')

    # call method to interpolate points
    from shybox.processing_points_toolkit.lib_proc_interpolate_rain import interpolate_griso

    grid = interpolate_griso(data, grid, **kwargs)

    # get grid values
    grid_values = grid.values
    # get grid coordinates
    grid_lon, grid_lat = grid["lon"].values, grid["lat"].values

    # analyze grid values
    valid_mask = np.isfinite(grid_values)
    n_total = grid_values.size
    n_valid = np.count_nonzero(valid_mask)
    n_invalid = n_total - n_valid
    coverage = (n_valid / n_total * 100) if n_total else 0.0

    # compute grid statistics
    if n_valid > 0:
        value_min, value_max = np.nanmin(grid_values), np.nanmax(grid_values)
        value_mean, value_std = np.nanmean(grid_values), np.nanstd(grid_values)
    else:
        value_min = value_max = value_mean = value_std = np.nan

    # info output grid
    logger_stream.info_status(f'Grid | Shape: {grid.shape}')
    logger_stream.info_status(f'BBox: [{np.nanmin(grid_lon):.4f}, {np.nanmin(grid_lat):.4f}, '
                              f'{np.nanmax(grid_lon):.4f}, {np.nanmax(grid_lat):.4f}]')
    logger_stream.info_status(
        f'Values | Min: {value_min:.4f} | Max: {value_max:.4f} | Mean: {value_mean:.4f} | Std: {value_std:.4f}')
    logger_stream.info_status(f'Quality | Valid: {n_valid}/{n_total} ({coverage:.2f}%) | NaN/Inf: {n_invalid}')

    # warn if grid contains no valid data
    if n_valid == 0:
        logger_stream.warning('Grid contains no valid values.')
    elif n_invalid > 0:
        logger_stream.warning(f'Grid contains {n_invalid} invalid cells ({100 - coverage:.2f}%).')

    # check grid result(s)
    if debug_results:
        plot_data(grid, title='interpolated grid --> rainfall')

    # info method start
    logger_stream.info_down('Interpolate rain points to grid ... DONE')

    return grid
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# helper to interpolate data
@as_process(input_type='pandas',
            input_adapter=None,
            args_adapter=None,
            output_adapter=None,
            output_type='xarray')
@with_logger(var_name='logger_stream')
def exec_interpolate_points_hs(
        points_hs: pd.DataFrame,
        satellite_sca: xr.DataArray, satellite_cp: xr.DataArray,
        s3m_hs: xr.DataArray,
        dem: xr.DataArray, m_bianco: xr.DataArray, m_paradiso: xr.DataArray,
        inv_combin: xr.DataArray = None, forest: xr.DataArray = None,
        debug_data: bool = False, debug_results: bool = False,
        **kwargs):

    # info method start
    logger_stream.info_up('Interpolate hs points to grid ... ')

    # check observed points
    if points_hs is None:
        logger_stream.error("Observed points are not defined. Interpolation cannot proceed.")
        raise ValueError("Observed points are None. Check your workflow configuration.")
    if not isinstance(points_hs, pd.DataFrame):
        logger_stream.error("Observed points format is not expected. Interpolation cannot proceed.")
        raise TypeError(f"Observed points must be a pandas DataFrame. Got {type(points_hs).__name__}.")
    # check if points are empty
    if points_hs.empty:
        logger_stream.warning("Observed points DataFrame is empty. Interpolation skipped.")
        logger_stream.info_down('Interpolate hs points to grid ... SKIPPED')
        return None

    # add options to kwargs
    kwargs['logger_stream'] = logger_stream

    # method to interpolate points data
    grid_sca, grid_sqa, grid_kernel, grid_snow_height = interp_hsnow(
        HS_df=points_hs,
        SCA_da=satellite_sca, CLOUD_da=satellite_cp,
        DEM_da=dem, Bianco_da=m_bianco, Paradiso_da=m_paradiso,
        Combin_da=inv_combin, foreste_da=forest,
        **kwargs)

    # check grid result(s)
    if debug_results:
        plot_data(grid_sca, title='interpolate points hs --> grid sca')
        plot_data(grid_sqa, title='interpolate points hs --> grid sqa')
        plot_data(grid_kernel, title='interpolate points hs --> grid kernel')
        plot_data(grid_snow_height, title='interpolate points hs --> grid snow height')

    # info method start
    logger_stream.info_down('Interpolate hs points to grid ... DONE')

    return grid_sca, grid_sqa, grid_kernel, grid_snow_height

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

# ----------------------------------------------------------------------------------------------------------------------
# helper to mask grid outside the reference
@as_process(input_type='tiff',
            input_adapter=None, args_adapter=None, output_adapter=None,
            output_type='tiff')
def exec_mask_grid(data_raw, ref=None, **kwargs):
    data_in = data_raw
    return data_in
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# helper to set null value over grid
@as_process(input_type='tiff',
            input_adapter=None, args_adapter=None, output_adapter=None,
            output_type='tiff')
def exec_set_null(data_raw, ref=None, **kwargs):
    return data_raw
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# helper to interpolate points to grid
@as_process(input_type='pandas',
            input_adapter=None,
            args_adapter=None,
            output_adapter={
                'data': {"method": "fx_to_dict", "kwargs": {}},
            },
            output_type='xarray')
@with_logger(var_name='logger_stream')
def exec_interpolate_points_air_temperature(
        data: Union[pd.DataFrame, None] = None,
        code: Union[pd.DataFrame, None] = None,
        time: pd.Timestamp = None,
        registry: Union[pd.DataFrame, None] = None,
        ref: xr.DataArray = None, terrain: xr.DataArray = None,
        variable_name_in: str = 'data', code_name_in: str = 'code',
        variable_name_out: str = 'data',
        longitude_coord: str = 'longitude', latitude_coord: str = 'latitude',
        longitude_dim: str = 'longitude', latitude_dim: str = 'latitude',
        time_dim: str = 'time',
        data_mandatory: bool = True, code_mandatory: bool = False,
        station_id_name: str = 'station_id',
        longitude_name_in: str = 'longitude', latitude_name_in: str = 'latitude',
        debug_results: bool = False,
        **kwargs):

    # message method start
    logger_stream.info_up('Interpolate air temperature points to grid ... ')

    # get time
    time = pd.Timestamp(time)

    # (1) select data (by time)
    data_step = _select_by_time(data, time, time_dim)

    # select coordinates and checks
    coordinates = [longitude_name_in, latitude_name_in]
    if variable_name_in in data_step.columns:
        selected = [variable_name_in, *coordinates, station_id_name, code_name_in]
        points = data_step.loc[:, [name for name in dict.fromkeys(selected) if name in data_step.columns]].copy()
    else:
        points = _wide_station_values(data_step, variable_name_in, station_id_name)

    # check select points
    if points.empty:
        message = f"Dataset 'data' has no '{variable_name_in}' observations for time '{time}'."
        if data_mandatory:
            raise RuntimeError(message)
        logger_stream.warning(message)
        logger_stream.info_down('Interpolate air temperature points to grid ... SKIPPED')
        return None

    # exit if terrain is not defined
    if terrain is None:
        logger_stream.error('No terrain data available')
        raise RuntimeError("Dataset 'terrain' must be defined.")

    # check coords of station to have the lat, lon point
    missing_coordinates = [name for name in coordinates if name not in points.columns]
    if missing_coordinates:
        # check if coords are
        if registry is None or station_id_name not in points.columns:
            raise RuntimeError("Station coordinates are required in 'data' or in a registry matched by station ID.")

        # get from registry the ids, lons and lats
        registry_id = kwargs.get('registry_code', 'code')
        registry_columns = {
            longitude_name_in: kwargs.get('registry_longitude', 'longitude'),
            latitude_name_in: kwargs.get('registry_latitude', 'latitude'),
        }
        registry_ids = pd.to_numeric(registry[registry_id], errors='coerce')

        # clean fields
        lookup = registry.loc[registry_ids.notna()].set_index(registry_ids.dropna())
        lookup = lookup.loc[~lookup.index.duplicated(keep='first')]
        station_ids = pd.to_numeric(points[station_id_name], errors='coerce')

        # update to store coordinates
        for name in missing_coordinates:
            points[name] = station_ids.map(lookup[registry_columns[name]])

    # get no data value
    no_data = kwargs.get('no_data_value', -9999)

    # (2) select data (by time)
    codes = pd.to_numeric(points.get(code_name_in, pd.Series(np.nan, index=points.index)), errors='coerce')
    code_step = _select_by_time(code, time, time_dim)
    if code_name_in not in code_step.columns:
        code_step = _wide_station_values(code_step, code_name_in, station_id_name)

    # get codes
    if station_id_name in points.columns and {station_id_name, code_name_in}.issubset(code_step.columns):
        station_ids = pd.to_numeric(points[station_id_name], errors='coerce')
        code_ids = pd.to_numeric(code_step[station_id_name], errors='coerce')
        code_values = pd.to_numeric(code_step[code_name_in], errors='coerce')
        lookup = pd.Series(code_values.to_numpy(), index=code_ids)
        lookup = lookup.loc[lookup.index.notna() & ~lookup.index.duplicated(keep=False)]
        codes = codes.where(np.isfinite(codes) & codes.ne(no_data), station_ids.map(lookup))

    # organize values, lats and lons
    values = pd.to_numeric(points[variable_name_in], errors='coerce')
    lons = pd.to_numeric(points[longitude_name_in], errors='coerce')
    lats = pd.to_numeric(points[latitude_name_in], errors='coerce')
    valid = np.isfinite(values) & values.ne(no_data) & np.isfinite(lons) & np.isfinite(lats)
    # check if code is mandatory or not
    if code_mandatory:
        has_code = np.isfinite(codes) & codes.ne(no_data)
        if not has_code.any():
            raise RuntimeError(f"Dataset 'code' has no '{code_name_in}' values matched to stations for time '{time}'.")
        valid &= has_code

    # check valid points
    if not valid.any():
        message = f"No valid points are available for time '{time}'."
        if data_mandatory:
            raise RuntimeError(message)
        logger_stream.warning(message)
        logger_stream.info_down('Interpolate air temperature points to grid ... SKIPPED')
        return None

    # prepare datasets to interpolate
    arr_lons, arr_lats = terrain[longitude_dim].values, terrain[latitude_dim].values
    grid_lons, grid_lats = np.meshgrid(arr_lons, arr_lats)
    logger_stream.info(f' ::: Time: "{time}"')
    logger_stream.info(f' ::: Points available: {valid.sum()}')

    # filter using only valid flag
    valid_values = values[valid].to_numpy()
    valid_lons, valid_lats = lons[valid].to_numpy(), lats[valid].to_numpy()

    # call interpolate method (standard)
    grid_values = interpolate_points2grid_base(
        valid_values, valid_lons, valid_lats,
        grid_lons=grid_lons, grid_lats=grid_lats,
    )

    # convert numpy array da xarray object
    grid_da = create_darray(
        grid_values, arr_lons, arr_lats, name=kwargs.get('variable_name', variable_name_out),
        coord_name_x=longitude_coord, coord_name_y=latitude_coord,
        dim_name_x=longitude_dim, dim_name_y=latitude_dim,
    )

    # add attributes to xarray object
    grid_da.attrs = {**data.attrs, **(code.attrs if code is not None else {})}

    # check results
    if debug_results:
        plot_data(grid_da, title=f'Interpolated air temperature | {time:%Y-%m-%d %H:%M}', plot_block=True)

    # message method end
    logger_stream.info_down('Interpolate air temperature points to grid ... DONE')

    return grid_da

# helper to extract ragistry values from data and not from registry
def _wide_station_values(frame: pd.DataFrame, value_name: str, station_id_name: str) -> pd.DataFrame:
    points = []
    if len(frame) == 1:
        for column, value in frame.iloc[0].items():
            if isinstance(column, str):
                name, _, station_id = column.rpartition(':')
                if name and station_id.isdecimal():
                    points.append((int(station_id), value))
    return pd.DataFrame(points, columns=[station_id_name, value_name])

# helper to select time
def _select_by_time(
        frame: Union[pd.DataFrame, None], time: pd.Timestamp, time_dim: str) -> pd.DataFrame:
    """Keep all station rows for an hour, using a datetime index or column."""
    if frame is None or frame.empty:
        return pd.DataFrame()
    if isinstance(frame.index, pd.DatetimeIndex):
        time_index = frame.index
    elif time_dim in frame.columns:
        time_index = pd.DatetimeIndex(pd.to_datetime(frame[time_dim], errors='coerce'))
    else:
        return pd.DataFrame()

    # Match local clock labels when only one side supplies a time zone.
    if time_index.tz is None:
        time = time.tz_localize(None)
    elif time.tzinfo is None:
        time = time.tz_localize(time_index.tz)
    return frame.loc[time_index == time].drop(columns=time_dim, errors='ignore')
# ----------------------------------------------------------------------------------------------------------------------
