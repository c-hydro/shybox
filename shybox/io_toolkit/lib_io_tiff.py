"""
Library Features:

Name:          lib_io_tiff
Author(s):     Fabio Delogu (fabio.delogu@cimafoundation.org)
Date:          '20261015'
Version:       '1.1.0'
"""

# ----------------------------------------------------------------------------------------------------------------------
# libraries
from __future__ import annotations

import os
import numpy as np
import xarray as xr
import rasterio

from shybox.default.lib_default_geo import crs_epsg
from shybox.io_toolkit.lib_io_utils import make_file_path
from shybox.geo_toolkit.lib_geo_coords import transform_from_coordinates, crs_from_coordinates

# common decorators
from shybox import with_logger, deprecated
# ----------------------------------------------------------------------------------------------------------------------

_NODATA_UNSET = object()


# ----------------------------------------------------------------------------------------------------------------------
# method to read file (internal for back compatibility
@deprecated(use='read_tiff_base', future_removal=True)
def _read_file_internal(path, file_variable=None):

    # open raster file
    with rasterio.open(path) as src:

        # read first band with mask
        tmp = src.read(1, masked=True)

        # get raster metadata
        transform = src.transform
        crs = src.crs

        # check raster orientation
        if transform.b != 0 or transform.d != 0:
            raise NotImplementedError("Rotated or sheared raster grids are not supported.")

        # compute pixel-center coordinates
        x = transform.c + (np.arange(src.width) + 0.5) * transform.a
        y = transform.f + (np.arange(src.height) + 0.5) * transform.e

        # convert masked values to NaN
        data_values = np.asarray(tmp.filled(np.nan), dtype=float)

        # ensure coordinates are ascending
        if x.size > 1 and x[1] < x[0]:
            x = x[::-1]
            data_values = data_values[:, ::-1]
        if y.size > 1 and y[1] < y[0]:
            y = y[::-1]
            data_values = data_values[::-1, :]

        # define variable name
        if isinstance(file_variable, list):
            file_variable = file_variable[0] if file_variable else None

        if file_variable is None:
            file_variable = "DATA"

        # create DataArray
        data = xr.DataArray(
            data_values,
            dims=("latitude", "longitude"),
            coords={"latitude": y, "longitude": x}, name=file_variable)

        # store geographical metadata
        data.attrs.update({"crs": crs.to_string() if crs is not None else None, "transform": tuple(transform)})

    return data
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# method to read tiff
@with_logger(var_name='logger_stream')
def read_tiff_base(
        file_name: str, var_name: str = "data", file_mandatory: bool = False,
        coord_name_x: str = "longitude", coord_name_y: str = "latitude",
        no_data: float = None, dtype=None):

    # check file
    if file_name is None:
        raise ValueError("'file_name' must be defined.")

    # check file availability
    if not os.path.exists(file_name):
        if file_mandatory:
            logger_stream.error(f'Mandatory file "{file_name}" was not found.')
            raise FileNotFoundError('Mandatory file not found: "{file_name}"')
        else:
            logger_stream.warning(f'Optional file "{file_name}" was not found. File will be skipped.')
            return None

    # read raster
    with rasterio.open(file_name) as src:

        # read first band
        data = src.read(1)
        # get metadata
        transform = src.transform
        crs = src.crs
        profile = src.profile.copy()
        src_nodata = src.nodata

        # cast dtype if requested
        if dtype is not None:
            data = data.astype(dtype)

        # get raster shape
        nrows, ncols = data.shape

        # compute cell-center coordinates
        x_coords = transform.c + (np.arange(ncols) + 0.5) * transform.a
        y_coords = transform.f + (np.arange(nrows) + 0.5) * transform.e

        # choose nodata
        nodata_value = (no_data if no_data is not None else src_nodata)

        # mask nodata
        if nodata_value is not None:
            data = np.where(data == nodata_value, np.nan, data)

        # create DataArray
        da = xr.DataArray(
            data,
            dims=(coord_name_y, coord_name_x),
            coords={
                coord_name_y: y_coords,
                coord_name_x: x_coords,
            },
            name=var_name
        )

        # store raster metadata
        da.attrs["transform"] = transform
        da.attrs["crs"] = crs
        da.attrs["nodata"] = nodata_value
        da.attrs["profile"] = profile

    return da
# ----------------------------------------------------------------------------------------------------------------------


# ----------------------------------------------------------------------------------------------------------------------
# method to write tiff file
@with_logger(var_name='logger_stream')
def write_tiff_base(
        path, data, attrs=None,
        transform=None, crs=None,
        name='NA',
        dtype="float32", nodata=_NODATA_UNSET, compress="deflate"):

    # info start
    logger_stream.info_up(f"Write file {path} ... ")

    # manage file path
    file_path, file_folder, file_name = make_file_path(path)
    # get values
    values = np.asarray(data)

    # check raster dimensions
    if values.ndim != 2: raise ValueError(f'Raster data must be 2D. Found shape: {values.shape}')

    # Read georeferencing from the input DataArray when the caller omits it.
    data_attrs = data.attrs if isinstance(data, xr.DataArray) else {}
    attrs = {**data_attrs, **(attrs or {})}
    if nodata is _NODATA_UNSET:
        nodata = attrs.get('nodata')
        if nodata is None:
            nodata = -9999.0

    # define transform (check different modes)
    if transform is None:
        transform = attrs.get('transform')
    if transform is None and isinstance(data, xr.DataArray):
        transform = data_attrs.get('transform')
        if transform is None:
            transform = transform_from_coordinates(data)

    # define crs (check different modes)
    if crs is None:
        crs = attrs.get('crs')
        if crs is None:
            crs = data_attrs.get('crs')
    if crs is None and isinstance(data, xr.DataArray):
        crs = crs_from_coordinates(data)

    # check transform
    if transform is None:
        logger_stream.error('Geographical info "transform" is defined by NoneType')
        raise ValueError('Raster transform is not defined. Supply a transform or a DataArray with regular spatial coordinates.')
    # check crs
    if crs is None:
        logger_stream.error('Geographical info "crs" is defined by NoneType')
        raise ValueError('Raster CRS is not defined. Supply a CRS or a DataArray with CRS metadata.')

    # write GeoTIFF
    with rasterio.open(
            file_path,
            "w",
            driver="GTiff", height=values.shape[0], width=values.shape[1],
            count=1, dtype=dtype, crs=crs, transform=transform,
            nodata=nodata,
            compress=compress) as dst:

        # write raster values
        dst.write(values.astype(dtype), 1)

        # set band name
        if name is not None and name != "NA":
            dst.set_band_description(1, str(name))

        # save attributes as metadata
        if attrs:
            metadata = {
                str(key): str(value)
                for key, value in attrs.items()
                if key not in ["transform", "crs"]
            }

            if metadata:
                dst.update_tags(**metadata)

    # info end
    logger_stream.info_down(f"Write file {path} ... DONE")

    return str(file_path)

# ----------------------------------------------------------------------------------------------------------------------
