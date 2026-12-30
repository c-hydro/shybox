Current release
======================================================================

Unreleased
----------

The :doc:`station launchers <workflows>` pass run status between downloaders
and converters using separate environment files. For the five converters
with launchers, set ``PATH_MONITORING_REPORT`` for :doc:`JSON reports <applications>`.
The snow height converter continues to use ``PATH_REPORT``.

SHYBOX 1.7.7 — Point-to-grid reports and dataset guides
-------------------------------------------------------

Released on 29 December 2026. The published dataset guides
group applications by HMC, NWP, OBS and S3M. Each :doc:`station converter <applications>` can check inputs, record outputs and skip completed runs.
Set ``PATH_REPORT`` to store the JSON reports. A new filename means a previous
``report_<date>.json`` file will not suppress the first run after upgrading.

The :doc:`monitoring` examples cover lifecycle records, resource sampling
and report files. Wheels now include runtime metadata, monitoring credits
and HMC namelist templates. See :doc:`installation` for the Python 3.10
minimum and the optional ``points`` dependencies.

Migration
~~~~~~~~~

* Import grid processes from ``shybox.processing_points_toolkit.points_to_grid_adapter``
  and time-series processes from ``points_to_timeseries_adapter`` in the same
  package. The old ``points_adapter`` module has been removed.
* Direct wind speed, humidity and incoming radiation interpolation returns
  unmasked NumPy arrays. The workflow adapters construct xarray grids, attach
  coordinates and units, and apply the terrain mask.
* Wind speed uses a single ``application.dynamic_data_src`` with ``path`` and
  ``file_name``. Other station settings retain their individual layouts.

SHYBOX 1.7.6 — From station observations to grids
----------------------------------------------------------------------

Released on 23 December 2026. Station workflows cover rain, air temperature,
snow height, humidity, wind and incoming radiation. Rain and temperature
can use station quality flags. The release reorganizes converters into
observation, forecast and model directories and updates GeoTIFF output.
See :doc:`applications` for the workflow map.

SHYBOX 1.7.5 — Station metadata and quality codes
----------------------------------------------------------------------

Released on 27 November 2026. The weather-station downloader preserves
quality codes and includes station metadata in hourly CSV files.

SHYBOX 1.7.4 — Hourly observations
----------------------------------------------------------------------

Released on 26 November 2026. The station and dam workflows read hourly
PostgreSQL observations and write one CSV per active variable and hour.

SHYBOX 1.7.3 — Deterministic and probabilistic time-series analysis
----------------------------------------------------------------------

Prepared on 20 November 2026. The HMC/Continuum analyzer provides separate
deterministic and probabilistic entry points, each with NetCDF and hydrograph
JSON examples. Ensemble outputs retain configured member IDs and missing
series, with shared observations on the common time and section axes. NetCDF
includes per-section column offsets, and JSON uses member-suffixed field names
for simulated series. See :ref:`hmc-time-series-analysis` for commands and
output layouts.

The :download:`changelog <../CHANGELOG>` contains the release history.
