"""
Library Features:

Name:          lib_utils_debug
Author(s):     Fabio Delogu (fabio.delogu@cimafoundation.org)
Date:          '20261229'
Version:       '1.2.0'

# Version history
# 1.2.0 (2026-12-29) Add station tables and maps with optional station labels and OpenStreetMap tiles.
# 1.1.0 (2026-01-23) Update debugging utilities.
# 1.0.0 (2025-01-23) First release of the lib_utils_debug library in SHYBOX.
"""
# ----------------------------------------------------------------------------------------------------------------------
# libraries
import logging
logging.getLogger('matplotlib.font_manager').setLevel(logging.WARNING)
logging.getLogger('matplotlib.colorbar').setLevel(logging.WARNING)

import shelve
import pickle
import os
import numpy as np
import pandas as pd
import xarray as xr
import matplotlib.pyplot as plt

from typing import Optional, Dict, Any, Union

# manage logger
try:
    from shybox.logging_toolkit.lib_logging_utils import with_logger
except Exception as e:
    from shybox.default.lib_default_log import logger_default
    logger_stream = logger_default(__name__)
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# method to read workspace obj
def read_workspace_obj(file_name):
    if os.path.exists(file_name):
        file_data = pickle.load(open(file_name, "rb"))
    else:
        file_data = None
    return file_data
# ----------------------------------------------------------------------------------------------------------------------


# ----------------------------------------------------------------------------------------------------------------------
# method to write workspace obj
def write_workspace_obj(file_name, file_data):
    if os.path.exists(file_name):
        os.remove(file_name)
    with open(file_name, 'wb') as file_handle:
        pickle.dump(file_data, file_handle, protocol=pickle.HIGHEST_PROTOCOL)
# ----------------------------------------------------------------------------------------------------------------------


# ----------------------------------------------------------------------------------------------------------------------
# method to write workspace variable(s)
def write_workspace_vars(file_name, **kwargs):
    # Remove old workspace
    if os.path.exists(file_name):
        os.remove(file_name)
    # Save new workspace
    file_handle = shelve.open(file_name, 'n')
    for key, value in iter(kwargs.items()):
        file_handle[key] = value
    file_handle.close()
# ----------------------------------------------------------------------------------------------------------------------


# ----------------------------------------------------------------------------------------------------------------------
# method to restore variable(s) workspace
def read_workspace_vars(file_name):
    file_handle = shelve.open(file_name)
    file_dict = {}
    for key in file_handle:
        file_dict[key] = file_handle[key]
    file_handle.close()
    return file_dict
# ----------------------------------------------------------------------------------------------------------------------


# ----------------------------------------------------------------------------------------------------------------------
# method to load a visible OpenStreetMap tile and reuse it for seven days
def _osm_tile(zoom, column, row):
    import io
    import time
    from pathlib import Path
    from urllib.request import Request, urlopen
    from matplotlib import get_cachedir

    cache = Path(get_cachedir()) / 'shybox-osm'
    path = cache / f'{zoom}-{column}-{row}.png'
    if path.exists() and time.time() - path.stat().st_mtime < 7 * 86400:
        return plt.imread(path)

    request = Request(f'https://tile.openstreetmap.org/{zoom}/{column}/{row}.png',
                      headers={'User-Agent': 'SHYBOX-station-view (https://github.com/c-hydro/shybox)'})
    with urlopen(request, timeout=4) as response:
        content = response.read()
    image = plt.imread(io.BytesIO(content), format='png')
    cache.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content)
    return image


# ----------------------------------------------------------------------------------------------------------------------
# method to align station coordinates with OpenStreetMap tiles
def _osm_background(ax, longitude, latitude):
    """Draw the visible tiles and return Web Mercator northings in degree-scaled units."""
    if np.any(np.abs(longitude) > 180) or np.any(np.abs(latitude) > 85.05112878):
        raise ValueError('Station coordinates are outside the Web Mercator domain.')
    northing = np.degrees(np.arcsinh(np.tan(np.radians(latitude))))

    # Fit a square viewport around the stations, with a minimum span for single points.
    span = min(360, max(0.05, np.ptp(longitude), np.ptp(northing)) * 1.25)
    west = np.clip((longitude.min() + longitude.max() - span) / 2, -180, 180 - span)
    south = np.clip((northing.min() + northing.max() - span) / 2, -180, 180 - span)
    zoom = int(np.floor(np.log2(720 / span)))
    width = 360 / (2 ** zoom)

    # Fetch at most three tiles per axis before modifying the plot.
    tiles = []
    for col in range(int((west + 180) / width), min(2 ** zoom, int(np.ceil((west + span + 180) / width)))):
        for row in range(max(0, int((180 - south - span) / width)), int(np.ceil((180 - south) / width))):
            left, top = col * width - 180, 180 - row * width
            tiles.append((_osm_tile(zoom, col, row), (left, left + width, top - width, top)))

    for image, extent in tiles:
        ax.imshow(image, extent=extent, origin='upper', alpha=0.8, zorder=0)
    ax.set(xlim=(west, west + span), ylim=(south, south + span))
    ax.yaxis.set_major_formatter(lambda y, _: f'{np.degrees(np.arctan(np.sinh(np.radians(y)))):.5f}°')
    ax.text(0.99, 0.01, '© OpenStreetMap contributors | openstreetmap.org/copyright',
            transform=ax.transAxes, ha='right', va='bottom', fontsize=8, zorder=5,
            bbox=dict(facecolor='white', edgecolor='none', alpha=0.9))
    return northing


# ----------------------------------------------------------------------------------------------------------------------
# method to inspect station observations before interpolation
def plot_points(data: pd.DataFrame, *, value_column='value', longitude_column='longitude',
                latitude_column='latitude', no_data_value=-9999, view='both', title=None,
                cmap='viridis', plot_block=False, flag_background: bool = False,
                flag_station: bool = False, station_id_name: str = 'station_id'):
    """Show raw station rows and/or a coordinate map of finite, non-missing values.

    Use view='table', 'map' or 'both'. The table previews up to 20 rows, including
    missing readings. Maps with up to 40 stations also label each point.
    Set flag_station=True to label points with station IDs alongside readings.
    Use station_id_name to select another column such as station_name.
    Set flag_background=True to fetch OpenStreetMap tiles for WGS84 coordinates.
    Table-only views and the default station map require no network access.
    """
    if view not in ('table', 'map', 'both'):
        raise ValueError("Station view must be 'table', 'map' or 'both'.")
    if data.empty:
        return None

    columns = [longitude_column, latitude_column, value_column]
    stations = data[station_id_name].to_numpy() if station_id_name in data else None
    if stations is None and station_id_name in data.index.names:
        stations = data.index.get_level_values(station_id_name).to_numpy()
    count = 2 if view == 'both' else 1
    fig, axes = plt.subplots(1, count, figsize=(7 * count, 6), squeeze=False, constrained_layout=True)
    fig.suptitle(title or 'Station observations')

    # Keep raw values visible so missing or malformed observations can be inspected.
    if view in ('table', 'both'):
        ax = axes[0, 0]
        preview = data[columns].head(20).copy()
        preview.insert(0, 'Station', stations[:20] if stations is not None
                       else data.index[:20].astype(str))
        ax.axis('off')
        ax.set_title(f'Showing {len(preview)} of {len(data)} observations')
        ax.table(cellText=preview.astype(str).values, colLabels=preview.columns, loc='center',
                 bbox=[0, 1 - (len(preview) + 1) / 22, 1, (len(preview) + 1) / 22])

    # Plot input readings before variable-specific range checks.
    if view in ('map', 'both'):
        ax = axes[0, -1]
        rows = data[columns].apply(pd.to_numeric, errors='coerce').to_numpy(dtype=float, na_value=np.nan)
        valid = np.isfinite(rows).all(axis=1)
        if no_data_value is not None:
            valid &= rows[:, 2] != no_data_value
        x, y, values = rows[valid].T
        ax.set(xlabel=longitude_column, ylabel=latitude_column, title=f'{len(values)} mapped observations')
        ax.grid(alpha=0.25)
        if len(values):
            if flag_background:
                try:
                    y = _osm_background(ax, x, y)
                except (OSError, ValueError, SyntaxError) as error:
                    logging.getLogger(__name__).warning('OpenStreetMap background unavailable: %s', error)
            points = ax.scatter(x, y, c=values, cmap=cmap, edgecolors='black', linewidths=0.5)
            fig.colorbar(points, ax=ax, label=value_column)
            if len(values) <= 40:
                labels = stations[valid] if flag_station and stations is not None else None
                for i, (lon, lat, value) in enumerate(zip(x, y, values)):
                    label = f'{value:g}'
                    if labels is not None and pd.notna(labels[i]):
                        label = f'{labels[i]}  {label}'
                    ax.annotate(label, (lon, lat), xytext=(4, 4), textcoords='offset points')
        else:
            ax.text(0.5, 0.5, 'No valid coordinates and values', ha='center', transform=ax.transAxes)

    plt.show(block=plot_block)
    if not plot_block:
        plt.pause(0.2)
    return fig
# ----------------------------------------------------------------------------------------------------------------------


# ----------------------------------------------------------------------------------------------------------------------
# helpers to filter variables to plot
@with_logger(var_name="logger_stream")
def _filter_vars(vars_to_plot: list, var_id: (None, int, list) = None)  -> (list, list):

    # check vars_to_plot
    if vars_to_plot is None or not vars_to_plot:
        return [], []
    # check var_id
    if var_id is None:
        return vars_to_plot, list(range(len(vars_to_plot)))

    # normalize to list of indices
    if isinstance(var_id, int):
        var_id_list = [var_id]
    elif isinstance(var_id, (list, tuple)):
        var_id_list = list(var_id)
    else:
        logger_stream.error("var_id must be None, int, or list/tuple of int")
        raise TypeError("var_id must be None, int, or list/tuple of int")

    filtered_ids = []
    for vid in var_id_list:

        if not isinstance(vid, int):
            logger_stream.error(f"Invalid var_id element {vid} (type={type(vid)}), must be int")
            raise TypeError(f"Invalid var_id element {vid} (type={type(vid)}), must be int")

        # clip negative values
        if vid < 0:
            if logger_stream is not None:
                logger_stream.warning(f"Negative var_id={vid} provided; interpreting as zero.")
            vid = 0

        # bounds check
        if vid < 0 or vid >= len(vars_to_plot):
            if logger_stream is not None:
                logger_stream.error(
                    f"var_id {vid} is out of range (0 to {len(vars_to_plot)-1})."
                )
            raise IndexError(f"var_id {vid} is out of range (0 to {len(vars_to_plot)-1}).")

        filtered_ids.append(vid)

    # remove duplicates but preserve order
    filtered_ids = list(dict.fromkeys(filtered_ids))

    filtered_vars = [vars_to_plot[i] for i in filtered_ids]
    return filtered_vars, filtered_ids

# method to plot xarray.Dataset variables for debugging
@with_logger(var_name="logger_stream")
def plot_data(data, var_name=None, var_id: (int, list, None) = None,
              var_min: (float, None) = None, var_max: (float, None) = None,
              strict_name: bool = False, cmap: str ="viridis", title=None, plot_block: bool = False):

    # numpy array case
    if isinstance(data, np.ndarray):
        if data.ndim != 2:
            logger_stream.error("NumPy array must be 2D.")
            raise TypeError(f"Unsupported NumPy array shape: {data.shape} (expect 2D)")

        var_label = var_name or "Array"

        plt.figure()
        plt.title(f"{title} - {var_label}" if title else var_label)

        im = plt.imshow(data, cmap=cmap)

        # Apply clim only if both are defined
        if (var_min is not None) and (var_max is not None):
            im.set_clim(var_min, var_max)

        cbar = plt.colorbar(im)
        cbar.set_label(var_label)

        plt.show(block=plot_block)
        plt.pause(0.2)
        return

    # xarray.DataArray case
    if isinstance(data, xr.DataArray):
        var_label = data.name or "DataArray"
        plt.figure()
        plt.title(f"{title} - {var_label}" if title else var_label)
        im = plt.imshow(data.values, cmap=cmap)

        # Apply clim only if both are defined
        if (var_min is not None) and (var_max is not None):
            im.set_clim(var_min, var_max)

        cbar = plt.colorbar(im)
        cbar.set_label(var_label)
        plt.show(block=plot_block)
        plt.pause(0.2)
        return

    # xarray.Dataset or dict-like case
    if not hasattr(data, "items"):
        logger_stream.error("Data must be an xarray.Dataset, xarray.DataArray, dict-like, or a 2D NumPy array.")
        raise TypeError(f"Unsupported data type: {type(data)}")

    # handle var_id precedence
    if var_id is not None:
        if var_name is not None:
            logger_stream.warning("Both var_name and var_id provided; var_id will take precedence.")
            var_name = None

    # select which variables to plot
    if var_name:
        # defined name variable to plot
        if var_name not in data:

            # check strict_name flag
            if strict_name:
                # raise error if var_name not found and strict_name is True
                logger_stream.error(f"Variable '{var_name}' not found in dataset.")
                raise KeyError(f"Variable '{var_name}' not found in dataset.")
            else:
                # search for all 2D variables to plot (if var_name not found but strict_name is False)
                vars_to_plot = [
                    name for name, da in data.items()
                    if hasattr(da, "ndim") and da.ndim == 2
                ]

                vars_to_print = ', '.join(vars_to_plot) if vars_to_plot else 'none'
                logger_stream.warning(f"Variable '{var_name}' not found in dataset. "
                                      f"Try to available variables {vars_to_print}.")
        else:
            # consider only the specified variable
            vars_to_plot = [var_name]
    else:
        # search for all 2D variables to plot
        vars_to_plot = [
            name for name, da in data.items()
            if hasattr(da, "ndim") and da.ndim == 2
        ]
        # check if any variable found
        if not vars_to_plot:
            logger_stream.warning("No 2D variables found to plot.")
            return

    # filter by var_id if provided
    vars_to_plot, id_to_plot = _filter_vars(vars_to_plot, var_id)

    # plot each selected variable
    for name in vars_to_plot:
        da = data[name]
        plt.figure()
        plt.title(f"{title} - {name}" if title else name)
        im = plt.imshow(da.values, cmap=cmap)
        cbar = plt.colorbar(im)
        cbar.set_label(name)
        plt.show(block=plot_block)
        plt.pause(0.2)
    return
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# method to dump xarray Dataset/DataArray to NetCDF with debug reporting
@with_logger(var_name="logger_stream")
def dump_data2nc(
    obj: Union[xr.Dataset, xr.DataArray],
    path: str = "test.nc",
    *,
    var_name: Optional[str] = None,
    overwrite: bool = True,
    compression: bool = True,
    complevel: int = 5,
    engine: str = "netcdf4",
    nc_format: str = "NETCDF4",
    extra_encoding: Optional[Dict[str, Dict[str, Any]]] = None,
    readback: bool = True,
    show_report: bool = True,
) -> Optional[xr.Dataset]:
    """
    Dump a Dataset/DataArray to NetCDF with debug reporting.

    Parameters
    ----------
    obj : xr.Dataset | xr.DataArray
        The object to write.
    path : str
        Output NetCDF path.
    var_name : str | None
        If obj is a DataArray, the name to use when converting to Dataset.
        If None, uses obj.name or 'data'.
    overwrite : bool
        Remove existing file at 'path' before writing.
    compression : bool
        Apply zlib compression to data variables.
    complevel : int
        Compression level (0–9) if compression is True.
    engine : str
        NetCDF engine ('netcdf4', 'h5netcdf', or 'scipy' for classic).
    nc_format : str
        NetCDF format passed to xarray ('NETCDF4', 'NETCDF4_CLASSIC', etc.).
    extra_encoding : dict | None
        Per-variable encoding overrides, e.g. {'var': {'_FillValue': -9999}}.
    readback : bool
        Re-open the file after writing to verify.
    show_report : bool
        Print a human-readable summary.

    Returns
    -------
    xr.Dataset | None
        The re-opened dataset if readback=True, else None.
    """
    # Normalize to a Dataset
    if isinstance(obj, xr.DataArray):
        name = var_name or (obj.name if obj.name is not None else "data")
        ds = obj.to_dataset(name=name)
    elif isinstance(obj, xr.Dataset):
        ds = obj
    else:
        logger_stream.error("obj must be an xarray.Dataset or xarray.DataArray.")
        raise TypeError("obj must be an xarray.Dataset or xarray.DataArray")

    # Prepare encodings
    enc: Dict[str, Dict[str, Any]] = {}

    # Start from user-provided overrides (if any)
    if extra_encoding:
        for k, v in extra_encoding.items():
            enc[k] = dict(v)

    # Add compression defaults where not explicitly given
    if compression:
        for v in ds.data_vars:
            enc.setdefault(v, {})
            enc[v].setdefault("zlib", True)
            enc[v].setdefault("complevel", complevel)

    # Remove existing file
    if overwrite and os.path.exists(path):
        os.remove(path)

    # Write to disk
    ds.to_netcdf(path, mode="w", format=nc_format, engine=engine, encoding=enc if enc else None)

    reopened = None
    if readback:
        # Open and decode normally; ensure resources are closed later
        reopened = xr.open_dataset(path, engine=engine)

        if show_report:
            # Build a concise report
            lines = []
            lines.append("=== NetCDF Debug Report ===")
            lines.append(f"File: {path}")
            lines.append(f"Engine: {engine} | Format: {nc_format}")
            lines.append("--- Dimensions ---")
            for d, n in reopened.dims.items():
                lines.append(f"  {d}: {n}")

            if reopened.coords:
                lines.append("--- Coordinates ---")
                for c in reopened.coords:
                    da = reopened.coords[c]
                    lines.append(f"  {c}: dtype={da.dtype}, size={da.size}")

            lines.append("--- Data Variables ---")
            for v in reopened.data_vars:
                da = reopened[v]
                # chunk info (if dask-chunked)
                chunk_str = None
                if hasattr(da.data, "chunks") and da.data.chunks is not None:
                    chunk_str = "x".join(
                        ["(" + ",".join(str(x) for x in ch) + ")" for ch in da.data.chunks]
                    )
                # encoding info as stored/read by xarray
                enc_kv = []
                for key in ("zlib", "complevel", "chunksizes", "_FillValue", "shuffle"):
                    if key in da.encoding:
                        enc_kv.append(f"{key}={da.encoding[key]}")
                enc_str = ", ".join(enc_kv) if enc_kv else "n/a"

                lines.append(
                    f"  {v}: dtype={da.dtype}, shape={tuple(da.shape)}, "
                    f"chunks={chunk_str or 'n/a'}, encoding[{enc_str}]"
                )

            # Print it once
            print("\n".join(lines))

    return reopened
# ----------------------------------------------------------------------------------------------------------------------
