"""
Library Features:

Name:          lib_dataset_generic
Author(s):     Fabio Delogu (fabio.delogu@cimafoundation.org)
Date:          '20261229'
Version:       '1.2.1'

# Version history
# 1.2.1 (2026-12-29) Convert named grid collections to datasets for default NetCDF output.
# 1.2.0 (2026-08-13) Updated dataset input and output handling.
# 1.0.0 (2025-02-05) First release of the lib_dataset_generic library in SHYBOX.
"""
# ----------------------------------------------------------------------------------------------------------------------
# libraries
from __future__ import annotations

import logging
logging.getLogger("findlibs").setLevel(logging.WARNING)
logging.getLogger("gribapi.bindings").setLevel(logging.WARNING)
logging.getLogger("cfgrib").setLevel(logging.ERROR)

import warnings
import os
import json
import datetime as dt

import xarray as xr
import numpy as np
import pandas as pd
import inspect

try:
    import geopandas as gpd
except ImportError:
    pass

from typing import Optional, Dict, Union

from shybox.generic_toolkit.lib_utils_file import fix_file_path
from shybox.io_toolkit.lib_io_ascii_grid import read_grid
from shybox.io_toolkit.lib_io_ascii_points import read_points_1d, read_points_2d, read_points_registry
from shybox.io_toolkit.lib_io_ascii_hmc import read_sections_db, read_sections_data, read_sections_registry, write_sections_data
from shybox.io_toolkit.lib_io_tiff import read_tiff_base, _read_file_internal
from shybox.io_toolkit.lib_io_grib import read_datasets_grib
from shybox.io_toolkit.lib_io_gzip import uncompress_and_remove
from shybox.io_toolkit.lib_io_nc_generic import to_nc_attrs
from shybox.io_toolkit.lib_io_nc_s3m import read_datasets_s3m, write_dataset_s3m
from shybox.io_toolkit.lib_io_nc_hmc import read_forcing_hmc, read_results_hmc, write_dataset_hmc, write_ts_hmc
from shybox.io_toolkit.lib_io_nc_other import read_dataset_itwater, write_dataset_itwater
from shybox.geo_toolkit.lib_geo_watersheds import read_geo, create_grid
from shybox.generic_toolkit.lib_utils_file import has_compression_extension
from shybox.time_toolkit.lib_utils_time import is_date
from shybox.logging_toolkit.lib_logging_utils import with_logger
from shybox.generic_toolkit.lib_utils_code import deprecated
from shybox.generic_toolkit.lib_utils_debug import plot_data

# wrappers
from shybox.io_toolkit.tiff_wrapper import write_tiff_watershed, write_tiff_grid2d
from shybox.io_toolkit.nc_wrapper import write_nc_rfarm_ensemble
from shybox.io_toolkit.json_wrapper import write_json_time_series_sections

# manage logger
try:
    from shybox.logging_toolkit.lib_logging_utils import with_logger
except Exception as e:
    from shybox.default.lib_default_log import logger_default
    logger_stream = logger_default(__name__)
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# method to check data format
@with_logger(var_name="logger_stream")
def check_data_format(data, file_format: str) -> None:
    """"
    Ensures that the data is compatible with the format of the dataset.
    """
    # add possibility to write a geopandas dataframe to a geojson or a shapefile
    if isinstance(data, np.ndarray) or isinstance(data, xr.DataArray):
        if not file_format in ['geotiff', 'netcdf']:
            raise ValueError(f'Cannot write matrix data to a {file_format} file.')

    elif isinstance(data, xr.Dataset):
        if file_format not in ['netcdf', 'geotiff']:
            raise ValueError(f'Cannot write a dataset to a {file_format} file.')
        
    elif isinstance(data, str):
        if file_format not in ['txt', 'file']:
            raise ValueError(f'Cannot write a string to a {file_format} file.')
        
    elif isinstance(data, dict):

        if file_format not in ['json', 'ascii', 'txt', 'tiff', 'tif', 'csv', 'netcdf', 'geotiff']:
            raise ValueError(f'Cannot write a dictionary to a {file_format} file.')

    elif 'gpd' in globals() and isinstance(data, gpd.GeoDataFrame):
        if file_format not in ['shp', 'json']:
            raise ValueError(f'Cannot write a geopandas dataframe to a {file_format} file.')
                
    elif 'pd' in globals() and isinstance(data, pd.DataFrame):
        if file_format not in ['csv', 'netcdf', 'ascii', 'txt', 'json']:
            raise ValueError(f'Cannot write a pandas dataframe to a {file_format} file.')
    
    elif format not in 'file':
        raise ValueError(f'Cannot write a {type(data)} to a {file_format} file.')
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# method to get zip from path
@with_logger(var_name="logger_stream")
def get_zip_from_path(path: str) -> (str, None):
    # get the zip extension
    extension = path.split('.')[-1]

    # check if the file is a ggip
    if extension == 'gz':
        return 'gzip'
    else:
        return None
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# method to get format from path
@with_logger(var_name="logger_stream")
def get_format_from_path(path: str) -> str:

    # get the file extension
    extension = path.split('.')[-1]

    # check if the file is a csv
    if extension == 'csv':
        return 'csv'
    # check if the file is a geotiff
    elif extension == 'tif' or extension == 'tiff':
        return 'geotiff'
    # check if the file is a netcdf
    elif extension in ['nc', 'nc4', 'netcdf']:
        return 'netcdf'
    # check if the file is a grib
    elif extension in ['grib', 'grb', 'grb2']:
        return 'grib'
    elif extension in ['json', 'geojson']:
        return 'json'
    elif extension == 'txt':
        return 'txt'
    elif extension == 'shp':
        return 'shp'
    elif extension in ['png', 'pdf']:
        return 'file'
    elif extension in ['tmp', 'temp']:
        return 'tmp'

    raise ValueError(f'File format not supported: {extension}')
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# method to read from file
@with_logger(var_name="logger_stream")
def read_from_file(
        path: str,
        file_format: Optional[str] = None, file_args: Optional[dict] = None, file_type: Optional[str] = None,
        file_variable: str | list[str] | None = "na") -> Union[xr.DataArray, xr.Dataset, pd.DataFrame]:

    # add suppress warnings
    rxr_logger = logging.getLogger('rioxarray')
    rxr_logger.setLevel(logging.ERROR)
    rio_logger = logging.getLogger('rasterio')
    rio_logger.setLevel(logging.ERROR)

    # check path (if blanks are present, remove them)
    path = fix_file_path(path)
    # get file format from path
    if file_format is None:
        file_format = get_format_from_path(path)

    # read the data from a csv
    if file_format == 'csv':
        data = pd.read_csv(path)

    # read the data from a json
    elif file_format == 'json':
        with open(path, 'r') as f:
            data = json.load(f)
            # understand if the data is actually in a geodataframe format
            if isinstance(data, dict) and 'features' in data.keys():
                data = gpd.read_file(path)

    # read the data from a txt file
    elif file_format in ['txt', 'ascii']:

        # manage different file types
        if file_type in ['grid', 'grid_2d']:

            data = read_grid(file_name=path)

        elif file_type == 'grid_geo':

            data = read_geo(file_name=path, name_data=file_variable)

        elif file_type == 'grid_obj':

            data = create_grid(file_raster=path, name_raster=file_variable)

        elif file_type == 'points_1d':

            # select args to configure method
            method_args = set_method_args(method=read_points_1d, args=file_args)
            # read data 1d format
            data = read_points_1d(file_path=path, header=True, **method_args)

        elif file_type == 'points_2d':

            # select args to configure method
            method_args = set_method_args(method=read_points_2d, args=file_args)
            # read section database (flood-proofs format)
            data = read_points_2d(file_path=path, **method_args)

        elif file_type == 'points_registry':

            # select args to configure method
            method_args = set_method_args(method=read_points_registry, args=file_args)
            # read section database (flood-proofs format)
            data = read_points_registry(file_path=path, **method_args)

        elif file_type == 'points_section_db':

            # select args to configure method
            method_args = set_method_args(method=read_sections_db, args=file_args)
            # read section database (flood-proofs format)
            data = read_sections_db(file_path=path, **method_args)

        elif file_type == 'points_section_hmc':

            # select args to configure method
            method_args = set_method_args(method=read_sections_registry, args=file_args)
            # read section registry (hmc format)
            data = read_sections_registry(filepath=path, **method_args)

        elif file_type == 'time_series_hmc':

            # select args to configure method
            method_args = set_method_args(method=read_sections_data, args=file_args)
            # read time series data (hmc format)
            data = read_sections_data(path=path, **method_args)

        elif file_type == 'points' or file_type == 'points_generic':

            # read generic points file
            with open(path, 'r') as f:
                data = f.readlines()

        else:
            logger_stream.warning(f'File type not defined for ascii reading: {file_type}. Using default reader.')
            with open(path, 'r') as f:
                data = f.readlines()

    # read the data from a shapefile
    elif file_format == 'shp':
        data:gpd.GeoDataFrame = gpd.read_file(path)

    # read the data from a geotiff (and similar formats)
    elif file_format in ['tiff', 'geotiff', 'tif']:

        # define default variable name
        if file_variable is None:
            file_variable = 'variable'

        # read the netcdf file according to the file type
        if file_type in ['grid', 'grid_2d']:

            # check if file_variable is a list
            if isinstance(file_variable, list):
                file_variable = file_variable[0] if file_variable else 'variable'

            # validate variable type
            if not isinstance(file_variable, str):
                raise TypeError(f"GeoTIFF variable name must be a string. Got {type(file_variable).__name__}.")

            # read tiff using base method
            data = read_tiff_base(file_name=path, var_name=file_variable)
        else:
            # read tiff usign an internal method for back compatibility
            logger_stream.warning(f'File type not defined for tiff reading: {file_type}. Using default reader.')
            data = _read_file_internal(path)

    # read the data from a netcdf (and similar formats)
    elif file_format in ['netcdf', 'nc', 'nc4']:

        # check if the file is compressed
        has_compression = has_compression_extension(path)
        # uncompress the file if needed
        if has_compression:
            file = uncompress_and_remove(path)
        else:
            file = path

        # read the netcdf file according to the file type
        if file_type == 'default' or file_type == 'as_is':
            data = xr.open_dataset(file)
        elif file_type == 'grid_s3m' or file_type == 'forcing_s3m':
            data = read_datasets_s3m(path=file)
        elif file_type == 'results_hmc':
            data = read_results_hmc(path=file)
        elif file_type == 'forcing_hmc':
            data = read_forcing_hmc(path=file)
        elif file_type == 'grid_itwater': # it_water project
            data = read_dataset_itwater(path=file)
        elif file_type in ['grid_hmc']:
            logger_stream.error(f'File type is not supported for netcdf reading: {file_type}. '
                                f'Check the available readers.')
            raise IOError('Reader is not supported for netcdf reading')
        else:
            # info warning if decoder is not set
            logger_stream.warning(f'File type not defined for netcdf reading: {file_type}. Using default reader.')

            # read data in generic mode
            data = xr.open_dataset(file, decode_cf=False)
            # check some attributes to ensure float type and then decode data
            for variable in data.variables.values():
                for attribute in ('scale_factor', 'add_offset'):
                    if attribute in variable.attrs:
                        variable.attrs[attribute] = float(variable.attrs[attribute])

                # convert string missing-value markers to numeric values.
                if 'missing_value' in variable.attrs:
                    if np.issubdtype(variable.dtype, np.number):
                        variable.attrs['missing_value'] = np.asarray(
                            variable.attrs['missing_value'], dtype=variable.dtype,)

            # decode data
            data = xr.decode_cf(data)

        # check if there is a single variable in the dataset
        if len(data.data_vars) == 1:
            data = data[list(data.data_vars)[0]]

        # remove the uncompressed file if needed
        if has_compression:
            if os.path.exists(file):
                os.remove(file)

    # read the data from a grib (and similar formats)
    elif file_format == 'grib':

        # check if the file is compressed
        has_compression = has_compression_extension(path)
        # uncompress the file if needed
        if has_compression:
            file = uncompress_and_remove(path)
        else:
            file = path

        # read grib data
        if file_type == 'grid_3d':
            method_args = set_method_args(method=read_datasets_grib, args=file_args)
            data = read_datasets_grib(file, **method_args)
        else:
            logger_stream.error(f'File type is not supported for grib reading: {file_type}. '
                                f'Check the available readers.')
            raise IOError('Reader is not supported for netcdf reading')

        # remove the uncompressed file if needed
        if has_compression:
            if os.path.exists(file):
                os.remove(file)

    # read the data from a png or pdf
    elif file_format == 'file':
        data = path

    # read the data from a tmp
    elif file_format == 'tmp':
        data = path

    else:
        logger_stream.error(f'File format not supported: {file_format}')
        raise ValueError(f'File format not supported: {file_format}')

    return data
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# method to write to file
@with_logger(var_name="logger_stream")
def write_to_file(data, path,
                  file_format: Optional[str] = None, file_type: Optional[str] = None,
                  append = False, **kwargs) -> None:

    # get time info (if available)
    time = kwargs.pop('time', None)

    # check path
    path = fix_file_path(path)

    # get file format from path
    if file_format is None:
        file_format = get_format_from_path(path)

    section_json = file_format == 'json' and file_type in ['time_series_hmc', 'ts_hmc']
    if section_json and append:
        raise ValueError('Time-series JSON writes a complete run; append is not supported.')

    # manage folder name
    folder = os.path.dirname(path)
    if len(folder) > 0 and not section_json:
        os.makedirs(os.path.dirname(path), exist_ok = True)
    if not os.path.exists(path):
        append = False

    # write the data to a ascii
    if file_format == 'ascii':
        if file_type == 'hydrograph_hmc':
            write_sections_data(path=path, df=data)
        elif file_type == 'time_series_hmc':
            write_sections_data(path=path, df=data)
        else:
            logger_stream.error(f'File type {file_type} not supported for format ascii writing.')
            raise NotImplementedError(f'File type {file_type} not supported for format ascii writing.')

    # write the data to a csv
    elif file_format == 'csv':
        if append:
            data.to_csv(path, mode = 'a', header = False)
        else:
            data.to_csv(path)

    # write the data to a json
    elif file_format == 'json':

        if file_type in ['time_series_hmc', 'ts_hmc']:

            kwargs.setdefault('var_mapping', kwargs.pop('map', None))
            return write_json_time_series_sections(data, path, time=time, **kwargs)

        else:

            # write a dictionary to a json
            if isinstance(data, dict):
                for key in data.keys():
                    if isinstance(data[key], np.ndarray):
                        data[key] = data[key].tolist
                    elif isinstance(data[key], dt.datetime):
                        data[key] = data[key].isoformat()
                if append:
                    with open(path, 'r') as f:
                        old_data = json.load(f)
                    old_data = [old_data] if not isinstance(old_data, list) else old_data
                    old_data.append(data)
                    data = old_data
                with open(path, 'w') as f:
                    json.dump(data, f, indent = 4)

            # write a geo dataframe to a json
            elif isinstance(data, gpd.GeoDataFrame):
                data.to_file(path, driver = 'GeoJSON')

    # write a geo dataframe to a shapefile
    elif file_format == 'shp':
        data.to_file(path)

    # write the data to a txt file
    elif file_format == 'txt':
        if append:
            with open(path, 'a') as f:
                f.writelines(data)
        else:
            with open(path, 'w') as f:
                f.writelines(data)

    # write the data to a geotiff
    elif file_format == 'geotiff':

        # check file type
        if file_type in (None, 'default'):
            # dump raster (backward to old settings)
            data.rio.to_raster(path, compress="LZW", dtype="float32")
        else:
            logger_stream.error(f'File type not supported for geotiff writing: {file_type}')
            raise ValueError(f'File type not supported for geotiff writing: {file_type}')

    elif file_format == 'tiff' or file_format == 'tif':

        # check file type
        if file_type == 'geo_watershed':

            # wrap the tiff base for watershed case
            write_tiff_watershed(data, file_path=path, **kwargs)

        elif file_type == 'grid_2d':

            # wrap the tiff base for grid 2d case
            write_tiff_grid2d(data, file_path=path, **kwargs)

        else:
            logger_stream.error(f'File type not supported for tiff writing: {file_type}')
            raise ValueError(f'File type not supported for tiff writing: {file_type}')

    # write the data to a netcdf
    elif file_format == 'netcdf':

        # check file type
        if file_type in ['grid_hmc', 'updating_hmc', 'forcing_hmc', 'hmc_forcing', 'hmc_updating']:

            # get units and mapping
            variable_units = kwargs.pop('units', None)
            variable_mapping = kwargs.pop('map', None)
            variable_compression = kwargs.pop('compress', True)

            # write hmc forcing datasets
            write_dataset_hmc(path=path, data=data, time=time, attrs_data=None,
                              var_units=variable_units, var_mapping=variable_mapping,
                              compression_flag=variable_compression,
                              **kwargs)

        elif file_type in ['time_series_hmc', 'ts_hmc']:

            # get units and mapping
            variable_units = kwargs.pop('units', None)
            variable_mapping = kwargs.pop('map', None)
            if isinstance(data, dict) and len(data) == 1:
                collection = next(iter(data.values()))
                if isinstance(collection, pd.DataFrame):
                    data = collection
            # write hmc time-series datasets
            write_ts_hmc(file_name=path, data=data, time=time, attrs_data=None,
                         data_units=variable_units, data_map=variable_mapping, **kwargs)

        elif file_type in ['grid_s3m', 'forcing_s3m']:
            variable_mapping = kwargs.pop('map', None) or {}
            variable_units = kwargs.pop('units', None) or {}
            if isinstance(data, dict):
                fields = {}
                for name, value in data.items():
                    if isinstance(value, xr.Dataset):
                        if len(value.data_vars) != 1:
                            raise ValueError(f'{name}: expected one S3M data variable.')
                        value = value[next(iter(value.data_vars))]
                    if not isinstance(value, xr.DataArray):
                        raise TypeError(f'{name}: S3M collections require xarray data with coordinates.')
                    fields[variable_mapping.get(name, name)] = value.copy(deep=True)
                data = xr.Dataset(fields)
                dimensions = {'longitude': 'X', 'latitude': 'Y', 'west_east': 'X', 'south_north': 'Y'}
                data = data.rename({name: target for name, target in dimensions.items() if name in data.dims})
            attrs_data = {
                variable_mapping.get(name, name): {'units': units}
                for name, units in variable_units.items()
            }
            write_dataset_s3m(path=path, data=data, time=time, attrs_data=attrs_data, **kwargs)
        elif file_type in ['grid_itwater', 'grid_3d_itwater', 'itwater']:
            write_dataset_itwater(path=path, data=data, time=time, attrs_data=None, **kwargs)
        elif file_type in ['default']:

            # adjust attributes to avoid not permitted format
            obj_data = to_nc_attrs(xr.Dataset(data) if isinstance(data, dict) else data)
            # dump to nc file
            obj_data.to_netcdf(path, format='NETCDF4', engine='netcdf4')

        elif file_type in ['grid_rfarm_nwp', 'grid_rfarm_ef']:

            options = dict(kwargs.pop('out_opts', {}) or {})
            mapping = kwargs.pop('map', {}) or {}

            units = kwargs.pop('units', {}) or {}
            variable = next(iter(mapping.values()), 'Rain')

            unit = units.get(variable, next(iter(units.values()), 'mm')) if isinstance(units, dict) else units
            options.setdefault('var_name', variable)
            options.setdefault('var_attrs', {'units': unit or 'mm'})

            write_nc_rfarm_ensemble(data, file_path=path, ref=kwargs.pop('ref', None), **options)

        else:
            logger_stream.error(f'File type not supported for netcdf writing: {file_type}')
            raise ValueError(f'File type not supported for netcdf writing: {file_type}')

    # write the data to a png or pdf (i.e. move the file)
    elif file_format == 'file':
        os.rename(data, path)
    else:
        logger_stream.error(f'File format not supported: {file_format}')
        raise ValueError(f'File format not supported: {file_format}')

# method to remove file
def rm_file(path) -> None:
    os.remove(path)
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# DECORATOR TO MAKE THE FUNCTION BELOW WORK WITH XR.DATASET
def withxrds(func):
    def wrapper(*args, **kwargs):

        if isinstance(args[0], xr.Dataset):
            obj_fx = None
            for var in args[0]:
                tmp_fx = func(args[0][var], **kwargs)

                if isinstance(tmp_fx, xr.DataArray):
                    if obj_fx is None:
                        obj_fx = xr.Dataset()
                    if hasattr(tmp_fx, 'name'):
                        var = tmp_fx.name
                elif isinstance(tmp_fx, str):
                    if obj_fx is None:
                        obj_fx = []
                elif tmp_fx is None:
                    pass

                else:
                    logger_stream.error(f'Expected tmp_fx is not a xr.DataArray or a str. Got {type(tmp_fx)} instead.')
                    raise ValueError(f'Expected tmp_fx is not a xr.DataArray or a str. Got {type(tmp_fx)} instead.')

                if isinstance(obj_fx, xr.Dataset):
                    if tmp_fx is not None:
                        obj_fx[var] = tmp_fx
                elif isinstance(obj_fx, list):
                    if tmp_fx is not None:
                        obj_fx.append(tmp_fx)
                elif obj_fx is None:
                    pass
                else:
                    logger_stream.error('Expected obj_fx is not a xr.Dataset or a str.')
                    raise ValueError(f'Expected obj_fx is not a xr.Dataset or a str. Got {type(obj_fx)} instead.')
            return obj_fx
        else:
            return func(*args, **kwargs)
    return wrapper

@deprecated(since='2026-10-06')
def with_dict(func):
    def wrapper(*args, **kwargs):
        if isinstance(args[0], dict):
            return dict({key: func(data, **kwargs) for key, data in args[0].items})
        else:
            return func(*args, **kwargs)
    return wrapper
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
## FUNCTIONS TO CLEAN DATA
@withxrds
@with_logger(var_name="logger_stream")
def straighten_dims(data: xr.DataArray, default_name: str='variable') -> xr.DataArray | None:

    # get variable name (fallback if missing)
    if data.name:
        var_name = data.name
    else:
        var_name = default_name

    # check info
    logger_stream.info(f"Check DataArray: {var_name} ... ")

    # If scalar (no dimensions), return None
    if data.dims == ():
        logger_stream.warning(f"DataArray {var_name} has no dimensions. Returning None.")
        logger_stream.info(f"Check DataArray: {var_name} ... FAILED.")
        return None
    else:
        # Otherwise return the DataArray
        logger_stream.info(f"Check DataArray: {var_name} ... DONE.")
        return data

# method to flat dims
@withxrds
def flat_dims(data: xr.DataArray, dim_x: str = 'longitude', dim_y: str = 'latitude'):

    # find available spatial coordinates
    def find_coord(name, alternatives):
        if name in data.coords:
            return name
        return next((coord for coord in alternatives if coord in data.coords), None)

    # detect longitude and latitude
    dim_x = find_coord(dim_x, ['longitude', 'lon', 'x', 'Longitude', 'X', 'Lon', 'LON'])
    dim_y = find_coord(dim_y, ['latitude', 'lat', 'y', 'Latitude', 'Y', 'Latitude', 'LAT'])

    # check coordinates
    if dim_x is None or dim_y is None:
        raise ValueError(f"Spatial coordinates not found. Available coordinates: {list(data.coords)}")

    # flatten longitude coordinates
    x = data[dim_x].values
    if x.ndim == 2:
        x = x[0, :]
        x_dim = data[dim_x].dims[1]
        data = data.drop_vars(dim_x)
        data = data.assign_coords({dim_x: (x_dim, x)})

    # flatten latitude coordinates
    y = data[dim_y].values
    if y.ndim == 2:
        y = y[:, 0]
        y_dim = data[dim_y].dims[0]
        data = data.drop_vars(dim_y)
        data = data.assign_coords({dim_y: (y_dim, y)})

    return data

# method to map dims
@withxrds
def map_dims(data: xr.DataArray,
             dims_geo: dict | None = None, *,
             create_dim_coords: bool = True, **kwargs) -> xr.DataArray:

    # if not defined return data
    if not dims_geo:
        return data

    # iterate over dimensions and coordinates mapping
    for dim_in, dim_out in dims_geo.items():

        # skip unchanged names
        if dim_in == dim_out:
            continue

        # rename dimensions
        if dim_in in data.dims:

            # target coordinate already exists and is compatible
            if dim_out in data.coords and data[dim_out].dims == (dim_in,):
                data = data.swap_dims({dim_in: dim_out})
            # target name is available
            elif dim_out not in data.dims and dim_out not in data.coords:
                data = data.rename({dim_in: dim_out})
            else:
                logging.warning(
                    f'Cannot rename dimension "{dim_in}" to "{dim_out}": '
                    'target name already exists or coordinate is incompatible.'
                )
                continue

        # rename coordinates that are not dimensions
        elif dim_in in data.coords:

            if dim_out not in data.dims and dim_out not in data.coords:
                data = data.rename({dim_in: dim_out})
            else:
                logging.warning(f'Cannot rename coordinate "{dim_in}" to "{dim_out}": target name already exists.')

    # ensure each mapped dimension has a coordinate
    for dim_out in dims_geo.values():

        if dim_out not in data.dims:
            continue

        # create missing dimension coordinates
        if dim_out not in data.coords:
            if not create_dim_coords:
                continue
            data = data.assign_coords({dim_out: np.arange(data.sizes[dim_out])})

        # ensure dimension coordinate is indexed
        if dim_out in data.coords and data[dim_out].dims == (dim_out,):
            if dim_out not in data.indexes:
                data = data.set_index({dim_out: dim_out})

    return data

@deprecated(use="map_dims", since="2026-10-16", use_new=False)
@withxrds
def map_dims_OLD(data: xr.DataArray,
             dims_geo: dict | None = None, *, create_dim_coords: bool = True, **kwargs) -> xr.DataArray:

    if not dims_geo:
        return data

    # rename dims that exist
    rename_dims = {k: v for k, v in dims_geo.items() if k in data.dims}
    # rename coords/variables that exist (important if time coord isn't the dim name)
    rename_coords = {k: v for k, v in dims_geo.items() if k in data.coords}

    rename_all = {**rename_dims, **rename_coords}
    if rename_all:
        with warnings.catch_warnings():
            warnings.filterwarnings(
                "ignore",
                message="rename .* does not create an index anymore.*",
                category=UserWarning,
            )
            data = data.rename(rename_all)

    # ensure each renamed dim has a coordinate with same name (optional but often needed)
    for dim_out in rename_dims.values():
        if dim_out in data.dims and dim_out not in data.coords:
            if not create_dim_coords:
                continue
            data = data.assign_coords({dim_out: np.arange(data.sizes[dim_out])})

        # only set_index when the coordinate exists and is 1D along that dim
        if dim_out in data.coords and data[dim_out].dims == (dim_out,):
            data = data.set_index({dim_out: dim_out})

    return data

# method to map coords
@deprecated(use="map_coords", since="2026-01-30", use_new=False)
@withxrds
def map_coords_OLD(data: xr.DataArray, coords_geo: dict = None, **kwargs) -> xr.DataArray:

    if coords_geo is not None:
        for coords_in, coords_out in coords_geo.items():
            if coords_in in list(data.coords):
                data = data.rename({coords_in: 'var_tmp'})
                crds = data['var_tmp'].values

                if crds.ndim == 2:

                    crds_ax1, crds_ax2 = crds[0, :], crds[:, 0]
                    check_ax1, check_ax2 = np.unique(crds_ax1).size == 1, np.unique(crds_ax2).size == 1

                    if not check_ax1 and check_ax2:
                        crds = crds_ax1
                    elif check_ax1 and not check_ax2:
                        crds = crds_ax2
                    else:
                        raise ValueError(f'Cannot map coordinates {coords_in} to {coords_out}.')

                    data['var_tmp'] = xr.DataArray(crds, dims=coords_out)

                with warnings.catch_warnings():
                    warnings.simplefilter("ignore")
                    data = data.rename({'var_tmp': coords_out})

    return data

@withxrds
@with_logger(var_name="logger_stream")
def map_coords(data: xr.DataArray, coords_geo: dict = None, *, drop_in: bool = False, **kwargs) -> xr.DataArray:

    if coords_geo is None:
        return data

    for coords_in, coords_out in coords_geo.items():
        if coords_in not in data.coords:
            continue

        crd = data.coords[coords_in]

        # If the incoming coord is actually a dimension name, xarray can rename cleanly
        if coords_in in data.dims and coords_in == crd.dims[0] and crd.ndim == 1:
            with warnings.catch_warnings():
                warnings.simplefilter("ignore")
                data = data.rename({coords_in: coords_out})
            continue

        # Otherwise, assign a new coordinate safely
        if crd.ndim == 2:
            d0, d1 = crd.dims  # e.g. ('latitude','longitude')

            ax1 = crd.isel({d0: 0}).values      # varies along d1
            ax2 = crd.isel({d1: 0}).values      # varies along d0

            # checks: is axis constant?
            check_ax1 = np.unique(ax1).size == 1
            check_ax2 = np.unique(ax2).size == 1

            if (not check_ax1) and check_ax2:
                # use ax1 along d1
                new_dim = d1
                new_vals = ax1
            elif check_ax1 and (not check_ax2):
                # use ax2 along d0
                new_dim = d0
                new_vals = ax2
            else:
                logger_stream.error(f"Cannot map 2D coordinate {coords_in} to 1D {coords_out} unambiguously.")
                raise ValueError(f"Cannot map 2D coordinate {coords_in} to 1D {coords_out} unambiguously.")

            data = data.assign_coords({coords_out: (new_dim, new_vals)})

        elif crd.ndim == 1:
            (new_dim,) = crd.dims
            data = data.assign_coords({coords_out: (new_dim, crd.values)})

        else:
            logger_stream.error(f"Unsupported coord ndim={crd.ndim} for {coords_in}")
            raise ValueError(f"Unsupported coord ndim={crd.ndim} for {coords_in}")

        if drop_in and coords_in != coords_out:
            data = data.drop_vars(coords_in)

    return data

# method to map vars
@withxrds
def map_vars(data: xr.DataArray, vars_data: Optional[Dict[str, str]] = None, **kwargs) -> xr.DataArray | None:

    """
    Rename DataArray.name based on vars_data.

    Dimensions and coordinates are preserved unchanged.

    Behavior:
    - If vars_data is None -> return data unchanged.
    - If data.name is None -> set to the first mapping value.
    - If data.name matches a key -> rename key -> value.
    - If data.name matches a value -> rename value -> key.
    - Otherwise -> return None.
    """

    # no variable mapping
    if vars_data is None:
        return data

    # get current variable name
    name = data.name
    # missing variable name
    if name is None:

        try:
            var_out = next(iter(vars_data.values()))
        except StopIteration:
            return None

        if isinstance(var_out, str):
            data.name = var_out
        elif isinstance(var_out, dict):
            data.name = var_out.get('var_out')
        else:
            raise RuntimeError(f"Unsupported vars_data definition: {var_out}")

        return data

    # forward mapping: var_in -> var_out
    if name in vars_data:
        var_out = vars_data[name]
        if isinstance(var_out, str):
            data.name = var_out
        elif isinstance(var_out, dict):
            data.name = var_out.get('var_out')
        else:
            raise RuntimeError(f"Unsupported vars_data definition: {var_out}")
        return data

    # reverse mapping: var_out -> var_in
    for var_in, var_out in vars_data.items():

        if isinstance(var_out, str):
            if var_out == name:
                data.name = var_in
                return data

        elif isinstance(var_out, dict):

            var_name = var_out.get('var_out')
            if var_name == name:
                data.name = var_in
                return data

        else:
            raise RuntimeError(f"Unsupported vars_data definition: {var_out}")

    # no mapping found
    return None

# method to map vars
@deprecated(use="map_vars", since="2026-01-27", use_new=True)
@withxrds
def map_vars_OLD(
    data: xr.DataArray,
    vars_data: Optional[Dict[str, str]] = None,
    **kwargs
) -> xr.DataArray | None:
    """
    Rename DataArray.name based on vars_data.

    Behavior (matches original intent):
    - If vars_data is None -> return data unchanged.
    - If data.name is None -> set to the first value in vars_data (insertion order) and return data.
    - If data.name matches a key in vars_data -> rename to its value and return data.
    - If data.name matches a value in vars_data -> rename back to its key and return data.
    - Otherwise -> return None.

    Note: mutation is in-place (like the original).
    """
    if vars_data is None:
        return data

    # If name is missing, set it to the first mapping value (if any)
    if data.name is None:
        try:
            data.name = next(iter(vars_data.values()))
            return data
        except StopIteration:
            # Empty dict: nothing to do
            return None

    name = data.name

    # Forward mapping: var_in -> var_out
    if name in vars_data:
        data.name = vars_data[name]
        return data

    # Reverse mapping: var_out -> var_in
    for var_in, var_out in vars_data.items():
        if isinstance(var_out, str):
            if var_out == name:
                data.name = var_in
                return data
        elif isinstance(var_out, dict):
            var_name = var_out['var_out']
            data.name = var_name
            return data
        else:
            raise RuntimeError(f"Unsupported vars_data: {var_out}")

    # No rule matched
    return None

@deprecated(since="2026-09-30")
@withxrds
def select_by_vars(data: xr.DataArray, vars_data: dict = None, **kwargs) -> (xr.DataArray, None):
    if vars_data is not None:
        for var_in, var_out in vars_data.items():
            var_file = data.name
            if var_file is not None:
                if var_in == var_file or var_out == var_file:
                    return data
                else:
                    return None
            else:
                return data
    return data

# method to select time
@deprecated(since="2026-11-02")
@withxrds
def select_by_time_OLD(
    da: xr.DataArray,
    when,
    *,
    tolerance: str | pd.Timedelta = "1H",
    active: bool = False
):
    """
    Select a time from a DataArray with optional tolerance logic.

    Parameters
    ----------
    da : xr.DataArray
        Must have a 'time' coordinate.
    when : str | pandas.Timestamp | numpy.datetime64
        Target timestamp.
    tolerance : str | pandas.Timedelta, default "1H"
        Max time difference allowed when no exact match is found.
    active : bool, default False
        If False: choose the previous time within tolerance (default behaviour).
        If True: choose the nearest time within tolerance (any side).

    Returns
    -------
    xr.DataArray | None
        The selected data (0D) or None if no valid time found.
    """

    # if no time selection is required
    if when is None:
        return da
    # if coords time is not in the data array
    if "time" not in da.coords:
        raise ValueError("DataArray must have a 'time' coordinate.")

    ts = pd.to_datetime(when)
    times = pd.to_datetime(da.time.values)
    tol = pd.to_timedelta(tolerance)

    # if exact match exists
    if ts in times:
        return da.sel(time=ts)

    # find candidate times within tolerance
    diffs = times - ts
    diffs_abs = abs(diffs)

    if active:
        # select nearest time (before or after) within tolerance
        idx = diffs_abs.argmin()
        if diffs_abs[idx] <= tol:
            return da.isel(time=idx)
    else:
        # select previous time (before only)
        mask_prev = diffs <= pd.Timedelta(0)
        if not mask_prev.any():
            return None
        diffs_prev = diffs_abs.where(mask_prev, pd.NaT)
        idx = diffs_prev.argmin()
        if pd.notna(diffs_prev[idx]) and diffs_prev[idx] <= tol:
            return da.isel(time=idx)

    return None

# ensure that time are defined by dates and not by numbers
@withxrds
def straighten_time(data: xr.DataArray, time_file: pd.Timestamp = None,
                    time_direction: str = 'left',
                    time_dim: str = 'time', time_freq: str ='h') -> xr.DataArray:

    if time_dim in list(data.dims):
        time_values = data[time_dim].values
        time_check = is_date(time_values[0])
        if not time_check:
            if time_file is not None:

                if time_direction == 'forward':
                    time_values = pd.date_range(start=time_file, periods=len(time_values), freq=time_freq)
                elif time_direction == 'backward':
                    time_values = pd.date_range(end=time_file, periods=len(time_values), freq=time_freq)
                else:
                    raise ValueError(f'Time direction {time_direction} not recognized.')

                data[time_dim] = time_values
            else:
                warnings.warn(f'Time values are not defined by dates. Time of the file is defined by NoneType.')

    return data

@withxrds
def straighten_data(
    data: xr.DataArray,
    dim_x: str = "longitude", dim_y: str = "latitude",
    coord_x: str = "longitude", coord_y: str = "latitude"
) -> xr.DataArray:

    # copy data
    da = data

    # Pick spatial dims if generic 'x'/'y' exist
    data_dims = list(da.dims)
    tmp_x = "x" if "x" in data_dims else dim_x
    tmp_y = "y" if "y" in data_dims else dim_y

    # If auxiliary coord names are present, map them onto the spatial dims
    if coord_x in da.coords and tmp_x in da.dims:
        da = da.assign_coords({tmp_x: da.coords[coord_x]})
    if coord_y in da.coords and tmp_y in da.dims:
        da = da.assign_coords({tmp_y: da.coords[coord_y]})

    # Ensure the x/y coordinates exist; if not, create simple index coords
    if tmp_x in da.dims and tmp_x not in da.coords:
        da = da.assign_coords({tmp_x: xr.DataArray(np.arange(da.sizes[tmp_x]), dims=tmp_x)})
    if tmp_y in da.dims and tmp_y not in da.coords:
        da = da.assign_coords({tmp_y: xr.DataArray(np.arange(da.sizes[tmp_y]), dims=tmp_y)})

    # Collapse 2-D rectilinear coords to 1-D when possible
    if tmp_x in da.coords:
        x_coord = da.coords[tmp_x]
        if x_coord.ndim == 2:
            # assume rectilinear: rows identical
            da = da.assign_coords({tmp_x: xr.DataArray(x_coord.isel({tmp_y: 0}).drop_vars([v for v in x_coord.coords]) if hasattr(x_coord, "coords") else x_coord[0, :], dims=tmp_x)})
    if tmp_y in da.coords:
        y_coord = da.coords[tmp_y]
        if y_coord.ndim == 2:
            # assume rectilinear: cols identical
            da = da.assign_coords({tmp_y: xr.DataArray(y_coord.isel({tmp_x: 0}).drop_vars([v for v in y_coord.coords]) if hasattr(y_coord, "coords") else y_coord[:, 0], dims=tmp_y)})

    # Reorder dims so that ... , tmp_y, tmp_x (keep other dims order)
    dims = list(da.dims)
    if tmp_x in dims and tmp_y in dims:
        others = [d for d in dims if d not in (tmp_y, tmp_x)]
        da = da.transpose(*others, tmp_y, tmp_x)

    # Ensure latitude (tmp_y) is descending
    if tmp_y in da.coords:
        yvals = da.coords[tmp_y].values
        if yvals[0] < yvals[-1]:
            da = da.sortby(tmp_y, ascending=False)

    # Normalize longitudes to [-180, 180] if they look like [0, 360]
    if tmp_x in da.coords:
        xvals = da.coords[tmp_x].values
        x_min = np.nanmin(xvals)
        x_max = np.nanmax(xvals)
        # Heuristic: if mostly in [0, 360] and spans > 180°, shift
        if (x_max > 180) and (x_min >= 0) and (x_max - x_min >= 180):
            new_x = (da.coords[tmp_x] + 180) % 360 - 180
            da = da.assign_coords({tmp_x: new_x})
            da = da.sortby(tmp_x)

    # Finally, rename dims back to user-requested names if we used 'x'/'y'
    if "x" in data_dims and dim_x != "x":
        da = da.rename({"x": dim_x})
    if "y" in data_dims and dim_y != "y":
        da = da.rename({"y": dim_y})

    return da
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
@deprecated(since="2026-09-30")
@withxrds
def reset_nan(data: xr.DataArray, nan_value = None) -> xr.DataArray:
    """
    Make sure that the nodata value is set to np.nan for floats and to the maximum integer for integers.
    """

    fill_value = data.attrs.get('_FillValue', None)
    if nan_value is None:
        data_type = data.dtype
        new_fill_value = np.nan if np.issubdtype(data_type, np.floating) else np.iinfo(data_type).max
    else:
        new_fill_value = nan_value

    if fill_value is None:
        data.attrs['_FillValue'] = new_fill_value
    elif not np.isclose(fill_value, new_fill_value, equal_nan = True):
        data = data.where(~np.isclose(data, fill_value, equal_nan = True), new_fill_value)
        data.attrs['_FillValue'] = new_fill_value

    return data
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# method to select variable
@withxrds
def select_variable(data: xr.DataArray, vars_data: dict = None, **kwargs) -> (str, None):

    if vars_data is not None:
        var_select = None
        for var_in, var_out in vars_data.items():
            var_data = data.name
            if var_data == var_in or var_data == var_out:
                var_select = var_data
                break
    else:
        var_select = data.name

    return var_select
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# method to select time
@withxrds
def select_by_time(
        da: xr.DataArray,
        when: Union[str, pd.Timestamp, pd.DatetimeIndex],
        *,
        tolerance: str | pd.Timedelta = "1h", active: bool = False) -> xr.DataArray | None:
    """
    Select one or multiple timestamps from a DataArray.

    Supports:
        - pd.Timestamp: select a single time
        - pd.DatetimeIndex: select multiple times

    If active=False, select the previous available time within tolerance.
    If active=True, select the nearest available time within tolerance.

    Returns None if no valid time selection is found.
    """

    # If no time selection is required
    if when is None:
        return da
    # Return data if it is 2D (no time selection required)
    if len(da.dims) == 2:
        return da

    # Check time coordinate
    if "time" not in da.coords:
        raise ValueError("DataArray must have a 'time' coordinate.")

    # Normalize requested time
    multiple_time = isinstance(when, pd.DatetimeIndex)

    if multiple_time:
        requested_times = when
    else:
        requested_times = pd.DatetimeIndex([pd.Timestamp(when)])

    # Check empty requested times
    if requested_times.empty:
        return None

    # Get available times and tolerance
    times = pd.DatetimeIndex(pd.to_datetime(da.time.values))
    tol = pd.to_timedelta(tolerance)

    # Check empty available times
    if times.empty:
        return None

    # Initialize selected indices
    selected_indices = []
    # Iterate over requested timestamps
    for ts in requested_times:

        # Check exact match
        if ts in times:
            idx = times.get_indexer([ts])[0]
            selected_indices.append(idx)
            continue

        # Compute time differences
        diffs = times - ts
        diffs_abs = abs(diffs)

        if active:

            # Select nearest time (before or after)
            idx = diffs_abs.argmin()
            if diffs_abs[idx] <= tol:
                selected_indices.append(idx)

        else:

            # Select previous time only
            mask_prev = diffs <= pd.Timedelta(0)
            if not mask_prev.any():
                continue

            # Find nearest previous time
            candidate_indices = np.flatnonzero(mask_prev)
            idx = candidate_indices[diffs_abs[mask_prev].argmin()]

            if diffs_abs[idx] <= tol:
                selected_indices.append(idx)

    # No valid time found
    if not selected_indices:
        return None
    # Return multiple time selections
    if multiple_time:
        return da.isel(time=selected_indices)

    # Return single time selection
    return da.isel(time=selected_indices[0])
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# method to select da by mapping (mapping_str = variable:workflow)
@with_logger(var_name="logger_stream")
@withxrds
def select_da_by_mapping(data: xr.DataArray,
    mapping_str: str = None, mapping_use: str ="value", mapping_delimiter: str =":"
):

    # No mapping provided → return unchanged
    if mapping_str is None:
        return data

    # Parse mapping string into key/value
    if mapping_delimiter in mapping_str:
        key, value = mapping_str.split(mapping_delimiter, 1)
    else:
        key, value = mapping_str, ""

    # Normalize key/value to stripped strings or None
    key = key.strip() if isinstance(key, str) and key.strip() else None
    value = value.strip() if isinstance(value, str) and value.strip() else None

    orig_name = data.name  # may be None

    def _no_mapping():
        """Handle the 'mapping does not apply' case."""
        if orig_name is not None:
            # DataArray already has a name → signal "no match" by returning None
            return None
        # DataArray has no name → keep it but warn
        logger_stream.warning(
            f"DataArray has no name; mapping (key={key!r}, value={value!r}) "
            f"does not apply. Returning original DataArray unchanged."
        )
        return data

    # mapping_use == "key": use key as target name, but only if it matches
    # or DataArray is unnamed.
    if mapping_use == "key":
        if not key:
            return _no_mapping()

        # If DA already has a different name, mapping does not apply
        if orig_name is not None and orig_name != key:
            return _no_mapping()

        # Either unnamed or already matching → rename to key (idempotent if equal)
        return data.rename(key)

    # mapping_use == "value": same logic, but with 'value'
    elif mapping_use == "value":
        if not value:
            return _no_mapping()

        if orig_name is not None and orig_name != value:
            return _no_mapping()

        return data.rename(value)

    elif mapping_use == "auto":
        # Prefer value
        if value:
            if orig_name is None or orig_name == value:
                return data.rename(value)
        # Fall back to key
        if key:
            if orig_name is None or orig_name == key:
                return data.rename(key)
        # Neither key nor value applicable
        return _no_mapping()

    else:
        logger_stream.error(f'Invalid mapping_use: {mapping_use!r}')
        raise ValueError(f"Invalid mapping_use: {mapping_use!r}")
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# method to rename da variables use variable template
@deprecated(since="2026-09-30")
@with_logger(var_name="logger_stream")
@withxrds
def rename_da_by_template_OLD(
    da: xr.DataArray,
    variable_template: dict = None,
    sep: str =":",
    use_value: bool =False,       # False => rename to KEY (default), True => rename to VALUE
    case_sensitive: bool =True,
    allow_tagless: bool = True,  **kwargs  # if no sep, treat whole name as the tag
):
    """
    Rename a single xarray.DataArray based on template['vars_data'] and a '<prefix><sep><tag>' name.

    Matching:
      - Extract <tag> as the substring after the last `sep`. If no sep and allow_tagless=True, use the full name.
      - Look up <tag> in template['vars_data'] keys (case-sensitive or not).
      - If matched:
          - new name = matched KEY (default) or VALUE if use_value=True.
        If not matched:
          - return unchanged, with status='missing'.

    Returns
    -------
    da_new : xarray.DataArray
    info : dict  # details for logging/debug
    """
    vars_data = dict(variable_template.get("vars_data", {}))
    if not isinstance(getattr(da, "name", None), (str, type(None))):
        logger_stream.error("DataArray must have a string (or None) name.")
        raise TypeError("DataArray must have a string (or None) name.")

    # Build normalized lookup (preserve canonical key for output)
    def norm(s): return s if case_sensitive else s.lower()
    key_index = {norm(k): k for k in vars_data.keys()}     # normalized -> canonical key
    val_index = {norm(k): v for k, v in vars_data.items()} # normalized -> value

    old_name = da.name or ""
    # derive tag
    if sep in old_name:
        tag = old_name.rsplit(sep, 1)[-1]
    else:
        if not allow_tagless:
            return da, {"status": "missing_sep", "old_name": old_name, "tag": None}
        tag = old_name

    ntag = norm(tag)
    if ntag not in key_index:
        return da, {"status": "missing", "old_name": old_name, "tag": tag}

    canonical_key = key_index[ntag]
    target_name = val_index[ntag] if use_value else canonical_key

    if target_name == old_name:
        info = {"status": "no_op", "old_name": old_name, "new_name": target_name}
        return da, info

    da_new = da.rename(target_name)
    info_new = {
        "status": "renamed", "old_name": old_name, "tag": tag,
        "matched_key": canonical_key, "new_name": target_name,
        "mode": "value" if use_value else "key",
        "case_sensitive": case_sensitive}

    return da_new, info
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# method to set data type
@withxrds
def set_type(data: xr.DataArray, nan_value=None) -> xr.DataArray:
    """Optimize data type while preserving name, coordinates and attributes."""

    if not isinstance(data, xr.DataArray):
        raise TypeError("Input data must be an xr.DataArray.")

    # convert only if necessary
    if data.dtype == np.float64:
        data = data.astype(np.float32, copy=False, keep_attrs=True)

    # replace missing values only if requested
    if nan_value is not None:
        data_name = data.name
        data_attrs = data.attrs.copy()

        data = reset_nan(data, nan_value)

        # restore metadata
        data.name = data_name
        data.attrs = data_attrs

    return data

@withxrds
@deprecated(use='set_type', since="2026-10-12")
def set_type_OLD(data: xr.DataArray, nan_value = None) -> xr.DataArray:
    """
    Make sure that the data is the smallest possible.
    """

    max_value = data.max()
    min_value = data.min()

    # check if output contains floats or integers
    if np.issubdtype(data.dtype, np.floating):
        if max_value < 2**31 and min_value > -2**31:
            data = data.astype(np.float32)
        else:
            data = data.astype(np.float64)
    elif np.issubdtype(data.dtype, np.integer):
        
        if min_value >= 0:
            if max_value <= 255:
                data = data.astype(np.uint8)
            elif max_value <= 65535:
                data = data.astype(np.uint16)
            elif max_value < 2**31:
                data = data.astype(np.uint32)
            else:
                data = data.astype(np.uint64)
                
            if nan_value is not None and not np.issubdtype(data.dtype, np.unsignedinteger):
                nan_value = None
        else:
            if max_value <= 127 and min_value >= -128:
                data = data.astype(np.int8)
            elif max_value <= 32767 and min_value >= -32768:
                data = data.astype(np.int16)
            elif max_value < 2**31 and min_value > -2**31:
                data = data.astype(np.int32)
            else:
                data = data.astype(np.int64)

            if nan_value is not None and not np.issubdtype(data.dtype, np.integer):
                nan_value = None

    return reset_nan(data, nan_value)
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# method to set the method arguments
@with_logger(var_name="logger_stream")
def set_method_args(
    method,args: dict = None, exclude: list = None,) -> dict:

    args = args or {}
    exclude = exclude or []

    method_keys = inspect.signature(method).parameters

    selected_args = {
        key: value
        for key, value in args.items()
        if key in method_keys and key not in exclude
    }

    logger_stream.info(f"Selected args for '{method.__name__}': " f"{list(selected_args.keys())}")

    return selected_args
# ----------------------------------------------------------------------------------------------------------------------
