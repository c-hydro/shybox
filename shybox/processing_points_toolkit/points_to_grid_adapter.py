"""
Library Features:

Name:          points_to_grid_adapter
Author(s):     Fabio Delogu (fabio.delogu@cimafoundation.org)
Date:          '20261229'
Version:       '1.4.1'

# Version history
# 1.4.1 (2026-12-29) Support shared terrain for GRISO, station grid masking and map debugging.
# 1.4.0 (2026-12-22) First recorded version of the points_to_grid_adapter library in SHYBOX.
"""
# ----------------------------------------------------------------------------------------------------------------------
# libraries
from typing import Union

import numpy as np
import pandas as pd
import xarray as xr

from shybox.generic_toolkit.lib_utils_debug import plot_data, plot_points
from shybox.io_toolkit.lib_io_utils import create_darray
from shybox.processing_points_toolkit.lib_proc_interpolate_air_temperature import interpolate_points_air_temperature
from shybox.processing_points_toolkit.lib_proc_interpolate_generic import interpolate_points2grid_base, mask_grid
from shybox.processing_points_toolkit.lib_proc_interpolate_hs import interp_hsnow
from shybox.processing_points_toolkit.lib_proc_interpolate_incoming_radiation import interpolate_points_incoming_radiation
from shybox.processing_points_toolkit.lib_proc_interpolate_relative_humidity import interpolate_points_relative_humidity
from shybox.processing_points_toolkit.lib_proc_interpolate_wind_speed import interpolate_points_wind_speed

# common decorators
from shybox import with_logger, as_process
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# helper to interpolate points to grid
@as_process(input_type='pandas', input_adapter=None, args_adapter=None,
            output_adapter={
                'data': {"method": "fx_to_dict", "kwargs": {}},
            },
            output_type='xarray')
@with_logger(var_name='logger_stream')
def exec_interpolate_points_rain(
        data: Union[pd.DataFrame, None] = None,
        debug_data: bool = False, debug_results: bool = True,
        code: Union[pd.DataFrame, None] = None,
        time: pd.Timestamp = None,
        registry: Union[pd.DataFrame, None] = None,
        ref: xr.DataArray = None,
        variable_name_in: str = 'data', code_name_in: str = 'code',
        variable_name_out: str = 'data',
        longitude_coord: str = 'longitude', latitude_coord: str = 'latitude',
        longitude_dim: str = 'longitude', latitude_dim: str = 'latitude',
        time_dim: str = 'time',
        data_mandatory: bool = True, code_mandatory: bool = False,
        station_id_name: str = 'station_id',
        longitude_name_in: str = 'longitude', latitude_name_in: str = 'latitude',
        terrain: xr.DataArray = None, **kwargs):

    # info algorithm start
    logger_stream.info_up('Interpolate rain points to grid ... ')

    # Accept the shared terrain input and preserve the original rain reference argument.
    if terrain is not None:
        ref = terrain
    if ref is None:
        logger_stream.error('Reference object must be defined by data array')
        raise RuntimeError('Data are mandatory to interpolate points to grid')

    # check data object
    if data is not None:
        if not isinstance(data, pd.DataFrame):
            raise TypeError(f"Observed points must be a pandas DataFrame. Got {type(data).__name__}.")
        if variable_name_in == 'data' and 'data' not in data and 'value' in data:
            variable_name_in = 'value'
        if longitude_name_in == 'longitude' and 'longitude' not in data and 'lon' in data:
            longitude_name_in = 'lon'
        if latitude_name_in == 'latitude' and 'latitude' not in data and 'lat' in data:
            latitude_name_in = 'lat'
    else:
        # points are not defined
        logger_stream.warning('Observed points are empty')
        return None

    # get time
    time = pd.Timestamp(time) if time is not None else None
    # get observations object
    observations = _select_station_observations(
        data, code, registry, ref, time, time_dim, variable_name_in, code_name_in,
        station_id_name, longitude_name_in, latitude_name_in, data_mandatory, code_mandatory,
        'rain', **kwargs)
    # check observations object
    if observations is None:
        return None
    # split values, lons and lats
    values, lons, lats, _ = observations

    # import the griso method
    from shybox.processing_points_toolkit.lib_proc_interpolate_rain import interpolate_griso

    # convert to stations dataframe
    stations = pd.DataFrame({'lon': lons, 'lat': lats, 'value': values}, dtype=float)

    # algorithm info
    logger_stream.info_status(f'Time: "{time}" | Points available: {len(stations)}')
    if longitude_dim == 'longitude' and 'longitude' not in ref.dims and 'lon' in ref.dims:
        longitude_dim = longitude_coord = 'lon'
    if latitude_dim == 'latitude' and 'latitude' not in ref.dims and 'lat' in ref.dims:
        latitude_dim = latitude_coord = 'lat'

    # adapt reference to the results
    target = ref.transpose(latitude_dim, longitude_dim).rename({latitude_dim: 'lat', longitude_dim: 'lon'})

    # call griso interpolate method
    rainfall = interpolate_griso(stations, target, **kwargs)

    # convert data to data array
    grid_da = create_darray(
        rainfall.values, target.lon.values, target.lat.values,
        name=kwargs.get('variable_name', variable_name_out),
        coord_name_x=longitude_coord, coord_name_y=latitude_coord,
        dim_name_x=longitude_dim, dim_name_y=latitude_dim,
    )
    # add attributes
    grid_da.attrs = {**rainfall.attrs, **data.attrs, **(code.attrs if code is not None else {})}

    # debug results
    if debug_results:
        plot_data(grid_da, title=f'Interpolated rain | {time}', plot_block=True)

    # info algorithm end
    logger_stream.info_down('Interpolate rain points to grid ... DONE')

    return grid_da
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# helper to interpolate snow heights data
@as_process(input_type='pandas',input_adapter=None,
            args_adapter=None,
            output_adapter=None, output_type='xarray')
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
# helper to interpolate points to grid
@as_process(input_type='pandas', input_adapter=None,
            args_adapter=None,
            output_adapter={'data': {"method": "fx_to_dict", "kwargs": {}},}, output_type='xarray')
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
        debug_results: bool = True,
        **kwargs):

    # message method start
    logger_stream.info_up('Interpolate air temperature points to grid ... ')

    # get time
    time = pd.Timestamp(time)

    observations = _select_station_observations(
        data, code, registry, terrain, time, time_dim, variable_name_in, code_name_in,
        station_id_name, longitude_name_in, latitude_name_in, data_mandatory, code_mandatory,
        'air temperature', **kwargs)
    if observations is None:
        return None
    values, lons, lats, elevations = observations

    # prepare datasets to interpolate
    arr_lons, arr_lats = terrain[longitude_dim].values, terrain[latitude_dim].values
    grid_lons, grid_lats = np.meshgrid(arr_lons, arr_lats)

    # info time/points available for the interpolation step
    logger_stream.info_status(f'Time: "{time}"')
    logger_stream.info_status(f'Points available: {len(values)}')

    # check if elevations valid are available or not
    if elevations.notna().any():
        try:
            # method to interpolate points using the isothermal layer
            grid_values, grid_diagnostics = interpolate_points_air_temperature(
                dem=terrain.transpose(latitude_dim, longitude_dim).values,
                grid_lons=grid_lons, grid_lats=grid_lats,
                temperatures=values.to_numpy(dtype=float),
                station_lons=lons.to_numpy(dtype=float),
                station_lats=lats.to_numpy(dtype=float),
                station_elevations=elevations.to_numpy(dtype=float, na_value=np.nan),
                dtrif=float(kwargs.get('dtrif', 2.0)),
            )
        except (ValueError, RuntimeError, TypeError, FloatingPointError, np.linalg.LinAlgError) as exc:

            # return data nan and empty if method fails
            logger_stream.warning(f'Air temperature interpolation skipped at {time}: {exc}. Returning a NaN grid.')
            grid_values, grid_diagnostics = np.full(grid_lons.shape, np.nan), {}

    else:
        # info warning if elevation are not available
        logger_stream.warning(f'No station elevations available at {time}. Using direct IDW.')

        # method to interpolate points using a base method
        grid_values = interpolate_points2grid_base(
            values.to_numpy(dtype=float), lons.to_numpy(dtype=float), lats.to_numpy(dtype=float),
            grid_lons=grid_lons, grid_lats=grid_lats,)
        grid_diagnostics = {}

    # convert numpy array da xarray object
    grid_da = create_darray(
        grid_values, arr_lons, arr_lats, name=kwargs.get('variable_name', variable_name_out),
        coord_name_x=longitude_coord, coord_name_y=latitude_coord,
        dim_name_x=longitude_dim, dim_name_y=latitude_dim,
    )

    # add attributes to xarray object
    grid_da.attrs = {**grid_diagnostics, **data.attrs, **(code.attrs if code is not None else {})}

    # check results
    if debug_results:
        plot_data(grid_da, title=f'Interpolated air temperature | {time:%Y-%m-%d %H:%M}', plot_block=True)

    # message method end
    logger_stream.info_down('Interpolate air temperature points to grid ... DONE')

    return grid_da
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# method to interpolate relative humidity points
@as_process(input_type='pandas', output_adapter={'data': {'method': 'fx_to_dict'}}, output_type='xarray')
def exec_interpolate_points_relative_humidity(
        data: pd.DataFrame, terrain: xr.DataArray, time: pd.Timestamp = None, time_dim: str = 'time',
        value_column: str = 'value', no_data_value: float = -9999.0, *, code=None,
        variable_name: str = 'relative_humidity', fill_value=None,
        longitude_coord='longitude', latitude_coord='latitude',
        flag_station: bool = False, station_id_name: str = 'station_id',
        flag_background: bool = False, debug_data: Union[bool, str] = False, debug_results: bool = False, **kwargs):

    # Select observations for the requested hour.
    points = data if time is None else _select_by_time(data, pd.Timestamp(time), time_dim)
    if points is None or points.empty:
        return None

    # Inspect the input table, station map or both before filtering.
    if debug_data:
        plot_points(
            points, value_column=value_column, no_data_value=no_data_value,
            longitude_column=kwargs.get('longitude_column', 'longitude'),
            latitude_column=kwargs.get('latitude_column', 'latitude'),
            view='both' if debug_data is True else debug_data, flag_background=flag_background,
            flag_station=flag_station, station_id_name=station_id_name,
            title=f'{variable_name} observations' + (f' | {time}' if time is not None else ''),
        )

    # Interpolate the station observations onto the terrain grid.
    fill_value = no_data_value if fill_value is None else fill_value
    grid_values = interpolate_points_relative_humidity(
        points, terrain, value_column=value_column, no_data_value=no_data_value, fill_value=fill_value,
        longitude_coord=longitude_coord, latitude_coord=latitude_coord, **kwargs,
    )

    # Create the DataArray, preserve spatial metadata and mask the terrain.
    longitude, latitude = terrain[longitude_coord], terrain[latitude_coord]
    grid = create_darray(
        grid_values, longitude.values, latitude.values, name=variable_name,
        coord_name_x=longitude_coord, coord_name_y=latitude_coord,
        dim_name_x=longitude.dims[0], dim_name_y=latitude.dims[0],
    ).assign_coords(terrain.coords)
    grid.attrs = {key: terrain.attrs[key] for key in ('crs', 'transform') if key in terrain.attrs}
    grid.attrs.update(units='%', nodata=fill_value)
    grid = mask_grid(grid, terrain, fill_value=fill_value)

    # Exclude missing cells from the debug color scale.
    if debug_results:
        plot_data(grid.where(grid != fill_value), title='Interpolated grid' + (f' | {time}' if time is not None else ''),
                  plot_block=False)
    return grid
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# method to interpolate wind speed points
@as_process(input_type='pandas', output_adapter={'data': {'method': 'fx_to_dict'}}, output_type='xarray')
def exec_interpolate_points_wind_speed(
        data: pd.DataFrame, terrain: xr.DataArray, time: pd.Timestamp = None, time_dim: str = 'time',
        value_column: str = 'value', no_data_value: float = -9999.0, *, code=None,
        variable_name: str = 'wind_speed', fill_value=None,
        longitude_coord='longitude', latitude_coord='latitude',
        flag_station: bool = True, station_id_name: str = 'station_id',
        flag_background: bool = True, debug_data: Union[bool, str] = False, debug_results: bool = False, **kwargs):

    # Select observations for the requested hour.
    points = data if time is None else _select_by_time(data, pd.Timestamp(time), time_dim)
    if points is None or points.empty:
        return None

    # Inspect the input table, station map or both before filtering.
    if debug_data:
        plot_points(
            points, value_column=value_column, no_data_value=no_data_value,
            longitude_column=kwargs.get('longitude_column', 'longitude'),
            latitude_column=kwargs.get('latitude_column', 'latitude'),
            view='both' if debug_data is True else debug_data, flag_background=flag_background,
            flag_station=flag_station, station_id_name=station_id_name,
            title=f'{variable_name} observations' + (f' | {time}' if time is not None else ''),
        )

    # Interpolate the station observations onto the terrain grid.
    fill_value = no_data_value if fill_value is None else fill_value
    grid_values = interpolate_points_wind_speed(
        points, terrain, value_column=value_column, no_data_value=no_data_value, fill_value=fill_value,
        longitude_coord=longitude_coord, latitude_coord=latitude_coord, **kwargs,
    )

    # Create the DataArray, preserve spatial metadata and mask the terrain.
    longitude, latitude = terrain[longitude_coord], terrain[latitude_coord]
    grid = create_darray(
        grid_values, longitude.values, latitude.values, name=variable_name,
        coord_name_x=longitude_coord, coord_name_y=latitude_coord,
        dim_name_x=longitude.dims[0], dim_name_y=latitude.dims[0],
    ).assign_coords(terrain.coords)
    grid.attrs = {key: terrain.attrs[key] for key in ('crs', 'transform') if key in terrain.attrs}
    grid.attrs.update(units='m/s', nodata=fill_value)
    grid = mask_grid(grid, terrain, fill_value=fill_value)

    # Exclude missing cells from the debug color scale.
    if debug_results:
        plot_data(grid.where(grid != fill_value), title='Interpolated grid' + (f' | {time}' if time is not None else ''),
                  plot_block=False)
    return grid
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# method to interpolate incoming radiation points
@as_process(input_type='pandas', output_adapter={'data': {'method': 'fx_to_dict'}}, output_type='xarray')
def exec_interpolate_points_incoming_radiation(
        data: pd.DataFrame, terrain: xr.DataArray, time: pd.Timestamp = None, time_dim: str = 'time',
        value_column: str = 'value', no_data_value: float = -9999.0, *, code=None,
        variable_name: str = 'incoming_radiation', fill_value=None,
        longitude_coord='longitude', latitude_coord='latitude',
        flag_station: bool = False, station_id_name: str = 'station_id',
        flag_background: bool = False, debug_data: Union[bool, str] = False, debug_results: bool = False, **kwargs):

    # Select observations for the requested hour.
    points = data if time is None else _select_by_time(data, pd.Timestamp(time), time_dim)
    if points is None or points.empty:
        return None

    # Inspect the input table, station map or both before filtering.
    if debug_data:
        plot_points(
            points, value_column=value_column, no_data_value=no_data_value,
            longitude_column=kwargs.get('longitude_column', 'longitude'),
            latitude_column=kwargs.get('latitude_column', 'latitude'),
            view='both' if debug_data is True else debug_data, flag_background=flag_background,
            flag_station=flag_station, station_id_name=station_id_name,
            title=f'{variable_name} observations' + (f' | {time}' if time is not None else ''),
        )

    # Interpolate the station observations onto the terrain grid.
    fill_value = no_data_value if fill_value is None else fill_value
    grid_values = interpolate_points_incoming_radiation(
        points, terrain, value_column=value_column, no_data_value=no_data_value, fill_value=fill_value,
        longitude_coord=longitude_coord, latitude_coord=latitude_coord, **kwargs,
    )

    # Create the DataArray, preserve spatial metadata and mask the terrain.
    longitude, latitude = terrain[longitude_coord], terrain[latitude_coord]
    grid = create_darray(
        grid_values, longitude.values, latitude.values, name=variable_name,
        coord_name_x=longitude_coord, coord_name_y=latitude_coord,
        dim_name_x=longitude.dims[0], dim_name_y=latitude.dims[0],
    ).assign_coords(terrain.coords)
    grid.attrs = {key: terrain.attrs[key] for key in ('crs', 'transform') if key in terrain.attrs}
    grid.attrs.update(units='W/m²', nodata=fill_value)
    grid = mask_grid(grid, terrain, fill_value=fill_value)

    # Exclude missing cells from the debug color scale.
    if debug_results:
        plot_data(grid.where(grid != fill_value), title='Interpolated grid' + (f' | {time}' if time is not None else ''),
                  plot_block=False)
    return grid
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# helper ot select observation (based on time selecition)
@with_logger(var_name='logger_stream')
def _select_station_observations(
        data, code, registry, terrain, time, time_dim, variable_name_in, code_name_in,
        station_id_name, longitude_name_in, latitude_name_in, data_mandatory, code_mandatory,
        quantity, **kwargs):

    """Select one observation per station column or long row and apply quality flags."""
    def select_step(frame):
        if quantity == 'rain' and frame is not None and (
                time is None or (time_dim not in frame and not isinstance(frame.index, pd.DatetimeIndex))):
            return frame
        return _select_by_time(frame, time, time_dim)

    # select time from dataframe
    data_step = select_step(data)

    # select coordinates and checks
    coordinates = [longitude_name_in, latitude_name_in]
    altitude_name_in = kwargs.get('altitude_name_in', 'altitude')
    if variable_name_in in data_step.columns:
        selected = [variable_name_in, *coordinates, station_id_name, code_name_in, altitude_name_in]
        points = data_step.loc[:, [name for name in dict.fromkeys(selected) if name in data_step.columns]].copy()
    else:
        points = _wide_station_values(data_step, variable_name_in, station_id_name)

    # check select points
    if points.empty:
        message = f"Dataset 'data' has no '{variable_name_in}' observations for time '{time}'."
        if data_mandatory:
            raise RuntimeError(message)
        logger_stream.warning(message)
        logger_stream.info_down(f'Interpolate {quantity} points to grid ... SKIPPED')
        return None

    # exit if terrain is not defined
    if terrain is None:
        logger_stream.error('No terrain data available')
        raise RuntimeError("Dataset 'terrain' must be defined.")

    no_data = kwargs.get('no_data_value', -9999)
    missing_values = (no_data, -9999, -9998)
    missing_coordinates = [name for name in coordinates if name not in points.columns]
    registry_id = kwargs.get('registry_code', 'code')
    registry_altitude = kwargs.get('registry_altitude', 'altitude')
    station_ids = pd.to_numeric(points[station_id_name], errors='coerce') if station_id_name in points else None
    elevations = pd.to_numeric(points.get(altitude_name_in, pd.Series(np.nan, index=points.index)), errors='coerce')
    elevations = elevations.where(np.isfinite(elevations) & ~elevations.isin(missing_values))
    if registry is not None and station_ids is not None and registry_id in registry:
        registry_columns = {
            longitude_name_in: kwargs.get('registry_longitude', 'longitude'),
            latitude_name_in: kwargs.get('registry_latitude', 'latitude'),
        }
        registry_ids = pd.to_numeric(registry[registry_id], errors='coerce')
        registry_lookup = registry.loc[registry_ids.notna()].set_index(registry_ids.dropna())
        registry_lookup = registry_lookup.loc[~registry_lookup.index.duplicated(keep='first')]
        for name in missing_coordinates:
            if registry_columns[name] in registry_lookup:
                points[name] = station_ids.map(registry_lookup[registry_columns[name]])
        if registry_altitude in registry_lookup and elevations.isna().any():
            registry_elevations = pd.to_numeric(station_ids.map(registry_lookup[registry_altitude]), errors='coerce')
            elevations = elevations.fillna(registry_elevations.where(
                np.isfinite(registry_elevations) & ~registry_elevations.isin(missing_values)
            ))
    if any(name not in points for name in missing_coordinates):
        raise RuntimeError("Station coordinates are required in 'data' or in a registry matched by station ID.")

    # Prefer embedded quality codes and fill gaps from matching stations.
    codes = None
    if code_name_in in points:
        codes = pd.to_numeric(points[code_name_in], errors='coerce')
        codes = codes.where(np.isfinite(codes) & ~codes.isin(missing_values))

    if code_name_in and station_ids is not None and code is not None and not code.empty:
        code_step = select_step(code)
        if code_name_in not in code_step.columns:
            code_step = _wide_station_values(code_step, code_name_in, station_id_name)
        if not code_step.empty and station_id_name in code_step:
            code_ids = pd.to_numeric(code_step[station_id_name], errors='coerce')
            code_values = pd.to_numeric(code_step[code_name_in], errors='coerce')
            lookup = pd.Series(code_values.to_numpy(), index=code_ids)
            lookup = lookup.loc[lookup.index.notna() & ~lookup.index.duplicated(keep=False)]
            matched = station_ids.map(lookup)
            matched = matched.where(np.isfinite(matched) & ~matched.isin(missing_values))
            codes = matched if codes is None else codes.fillna(matched)

    # organize values, lats and lons
    values = pd.to_numeric(points[variable_name_in], errors='coerce')
    lons = pd.to_numeric(points[longitude_name_in], errors='coerce')
    lats = pd.to_numeric(points[latitude_name_in], errors='coerce')
    valid = np.isfinite(values) & ~values.isin(missing_values) & np.isfinite(lons) & np.isfinite(lats)
    if quantity == 'rain':
        valid &= values.ge(0) & values.ne(kwargs.get('station_no_data', -9999))

    if codes is not None and codes.notna().any():
        valid &= codes.le(8) | (codes.isna() & (not code_mandatory))
    elif code_mandatory:
        raise RuntimeError(f"Dataset 'code' has no '{code_name_in}' values matched to stations for time '{time}'.")

    # check valid points
    if not valid.any():
        message = f"No valid points are available for time '{time}'."
        if data_mandatory:
            raise RuntimeError(message)
        logger_stream.warning(message)
        logger_stream.info_down(f'Interpolate {quantity} points to grid ... SKIPPED')
        return None

    return values[valid], lons[valid], lats[valid], elevations[valid]

# helper to adapt stations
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
