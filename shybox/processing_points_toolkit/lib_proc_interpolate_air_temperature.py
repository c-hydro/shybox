"""
Library Features:

Name:          lib_proc_interpolate_generic
Author(s):     Fabio Delogu (fabio.delogu@cimafoundation.org)
Date:          '20260928'
Version:       '1.1.0'
"""

# ----------------------------------------------------------------------------------------------------------------------
# libraries
import warnings

import numpy as np
from scipy.optimize import newton
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# helper to mimic the matlab behaviour
def _matlab_round(value):
    # MATLAB rounds half-integers away from zero.
    return np.sign(value) * np.floor(np.abs(value) + 0.5)

# helper to polynomial part
def _safe_polynomial_root(coefficients, target, initial=100.0):
    # MATLAB fzero uses a scalar initial guess; scipy.newton is an approximation.
    with warnings.catch_warnings():
        warnings.simplefilter('ignore', RuntimeWarning)
        try:
            root = newton(lambda x: np.polyval(coefficients, x) - target,
                          x0=initial, maxiter=100)
            return float(root) if np.isfinite(root) else np.nan
        except (RuntimeError, OverflowError, ZeroDivisionError, ValueError):
            return np.nan

# method to identify the isothermal layer
def identify_isothermal_layer(temperatures, elevations, dtrif):
    order = np.argsort(elevations, kind='stable')
    z = np.asarray(elevations, dtype=float)[order]
    t = np.asarray(temperatures, dtype=float)[order]
    if len(z) < 2 or np.ptp(z) == 0:
        raise ValueError('Insufficient elevation variation for regression.')
    linear = np.polyfit(z, t, 1)
    fitted_linear = np.polyval(linear, z)
    reference_temperature = np.mean(t)
    denominator = np.sum((t - reference_temperature) ** 2)
    numerator = np.sum((fitted_linear - reference_temperature) ** 2)
    r2 = numerator / denominator if denominator else np.nan
    with np.errstate(divide='ignore', invalid='ignore'):
        snow_linear = float(_matlab_round((dtrif - linear[1]) / linear[0]))
        zero_linear = float(_matlab_round(-linear[1] / linear[0]))
    snow_linear = max(snow_linear, 100) if np.isfinite(snow_linear) else np.nan
    zero_linear = max(zero_linear, 300) if np.isfinite(zero_linear) else np.nan
    snow, zero, trif = snow_linear, zero_linear, float(dtrif)
    coefficients, regression_type = linear, 'linear'

    if not (r2 > 0.9) and len(z) >= 6 and len(np.unique(z)) >= 6:
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            polynomial = np.polyfit(z, t, 5)
        inflections = np.roots(np.polyder(polynomial, 2))
        real_roots = inflections[np.abs(inflections.imag) < 1e-8].real
        real_roots = real_roots[(real_roots >= 0) & (real_roots <= 3800)]
        real_roots.sort()
        slopes = np.polyval(np.polyder(polynomial), real_roots)
        if len(real_roots) == 3 and slopes[0] < 0:
            intercepts = np.polyval(polynomial, real_roots) - slopes * real_roots
            with np.errstate(divide='ignore', invalid='ignore'):
                x1 = (intercepts[1] - intercepts[2]) / (slopes[2] - slopes[1])
            if x1 < real_roots[2]:
                x1 = real_roots[2]
            snow = float(_matlab_round(x1))
            trif = float(np.polyval(polynomial, snow))
            x3 = np.arange(0, 1001, dtype=float)
            y3 = np.polyval(polynomial, x3)
            if trif < -2:
                trif = -2.0
                snow = 300.0 if np.max(y3) < -2 else _safe_polynomial_root(polynomial, -2)
            elif trif > 2:
                trif = 2.0
                snow = snow_linear if np.min(y3) > 2 else _safe_polynomial_root(polynomial, 2)
            extension = np.arange(z[-1] + 1, 5701, 100, dtype=float)
            x = np.concatenate((z, extension))
            f = np.polyval(polynomial, x)
            tangent3 = slopes[2] * x + intercepts[2]
            f = np.minimum(f, tangent3)
            tangent1 = slopes[0] * x + intercepts[0]
            f = np.maximum(f, tangent1)
            coefficients = np.polyfit(x, f, 5)
            regression_type = 'polynomial_degree_5'
            snow = _safe_polynomial_root(coefficients, 2)
            zero = _safe_polynomial_root(coefficients, 0)

    if not np.isfinite(zero):
        zero = zero_linear
    if np.isfinite(zero):
        zero = max(zero, 300)
    if not np.isfinite(snow) or snow < 300:
        snow = snow_linear
    if np.isfinite(zero) and np.isfinite(snow) and zero < snow:
        zero = snow + 100
    if not np.isfinite(snow):
        snow = 3100.0
    return coefficients, {
        'freezing_level_m': zero, 'snow_level_m': snow,
        'snow_level_temperature': trif, 'regression_type': regression_type,
    }

# method to interpolate air temperature values using the isothermal layer
def interpolate_points_air_temperature(dem, grid_lons, grid_lats, temperatures, station_lons,
                                       station_lats, station_elevations, dtrif):

    dem = np.asarray(dem, dtype=float)
    grid_lons, grid_lats = np.asarray(grid_lons), np.asarray(grid_lats)
    temperatures = np.asarray(temperatures, dtype=float)
    station_lons = np.asarray(station_lons, dtype=float)
    station_lats = np.asarray(station_lats, dtype=float)
    station_elevations = np.asarray(station_elevations, dtype=float)

    valid = (np.isfinite(temperatures) & np.isfinite(station_elevations)
             & np.isfinite(station_lons) & np.isfinite(station_lats)
             & (temperatures > -100) & (station_elevations > -100))

    temperatures, station_lons, station_lats, station_elevations = (
        array[valid] for array in
        (temperatures, station_lons, station_lats, station_elevations))

    coefficients, diagnostics = identify_isothermal_layer(temperatures, station_elevations, dtrif)
    iso_map = np.polyval(coefficients, dem)
    dx = float(np.median(np.abs(np.diff(grid_lons[0]))))
    dy = float(np.median(np.abs(np.diff(grid_lats[:, 0]))))

    if not np.isclose(dx, dy, rtol=1e-4):
        warnings.warn('DEM longitude and latitude cell sizes differ; MATLAB assumes one cell size.')
    if grid_lats[0, 0] > grid_lats[-1, 0] and grid_lons[0, 0] < grid_lons[0, -1]:
        row = np.ceil(np.abs(np.max(grid_lats) - station_lats) / dx).astype(int) - 1
        col = np.ceil(np.abs(np.min(grid_lons) - station_lons) / dx).astype(int) - 1
    else:
        row = np.abs(grid_lats[:, 0, None] - station_lats).argmin(axis=0)
        col = np.abs(grid_lons[0, :, None] - station_lons).argmin(axis=0)
    inside = (row >= 0) & (row < dem.shape[0]) & (col >= 0) & (col < dem.shape[1])
    row, col = row[inside], col[inside]
    temperatures, station_lons, station_lats = (
        array[inside] for array in (temperatures, station_lons, station_lats))
    residuals = temperatures - iso_map[row, col]
    finite = np.isfinite(residuals)
    residuals, station_lons, station_lats = (
        array[finite] for array in (residuals, station_lons, station_lats))
    if len(residuals) == 0:
        raise RuntimeError('No stations with valid DEM values are available.')
    weighted_sum = np.zeros_like(dem, dtype=float)
    weight_sum = np.zeros_like(dem, dtype=float)
    exact_sum = np.zeros_like(dem, dtype=float)
    exact_count = np.zeros_like(dem, dtype=int)
    for residual, lon, lat in zip(residuals, station_lons, station_lats):
        distance = np.hypot(lon - grid_lons, lat - grid_lats)
        exact = distance == 0
        exact_sum[exact] += residual
        exact_count[exact] += 1
        with np.errstate(divide='ignore', invalid='ignore'):
            weight = np.where(exact, 0.0, 1.0 / distance**2)
        weighted_sum += residual * weight
        weight_sum += weight
    with np.errstate(divide='ignore', invalid='ignore'):
        residual_map = weighted_sum / weight_sum
    residual_map = np.where(exact_count > 0,
                            exact_sum / np.maximum(exact_count, 1), residual_map)
    output = iso_map + residual_map
    output[(dem < 0) | ~np.isfinite(dem)] = np.nan
    diagnostics['stations_used'] = len(residuals)

    return output, diagnostics
# ----------------------------------------------------------------------------------------------------------------------
