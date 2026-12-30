Current release
======================================================================

SHYBOX 1.7.8 — Station launchers and JSON settings
---------------------------------------------------

Released on 30 December 2026. The
`complete source ZIP <https://github.com/c-hydro/shybox/releases/download/main/1.7.8/shybox-1.7.8.zip>`_
includes five station converters and two downloaders with their Bash
launchers and JSON profiles. See :doc:`installation` for the file locations
and :doc:`dataset/obs` for the report settings.

The :doc:`station launchers <workflows>` pass run status between downloaders
and converters using separate environment files. For the five converters
with launchers, set ``PATH_MONITORING_REPORT`` for :doc:`JSON reports <dataset/obs>`.
The snow height converter continues to use ``PATH_REPORT``.

SHYBOX 1.7.7 — Point-to-grid reports and dataset guides
-------------------------------------------------------

Released on 29 December 2026. The :doc:`dataset guides <dataset/index>`
group applications by HMC, NWP, OBS and S3M. Each :doc:`station converter
<dataset/obs>` can check inputs, record outputs and skip completed runs.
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

Prepared on 23 December 2026. The :ref:`dataset application map <prepare-datasets>`
pairs each converter with its settings and covers domain merging, time
merging and rainfall disaggregation. Update script paths to include the
new ``obs``, ``nwp``, ``hmc`` or ``s3m`` subdirectory.

The point-to-grid adapter supports six observed variables. Rain and temperature
can use quality flags from station rows or a separate table. GeoTIFF output
uses the grid coordinates and missing-value metadata. Incomplete dataset
paths now raise an error before cache lookup or file access.

See :ref:`external-toolkit-setup` to download PRISM and RFarm.

SHYBOX 1.7.5 — Weather-station CSV metadata and quality codes
----------------------------------------------------------------------

Prepared on 27 November 2026. The weather-station downloader writes the
full observation metadata after the original six CSV columns. Finite
PostgreSQL quality codes are preserved. Missing or non-finite codes default
to zero, as in the MATLAB Drops workflow. Missing measurements keep the
configured marker. See :doc:`downloader_workflows` for the CSV schema and
quality-code handling.

The 30 November update on ``main`` adds direct station CSV support to the
air-temperature point-to-map converter, an optional grid preview, and GeoTIFF
georeferencing from the input array. The :doc:`applications` guide covers the
analyzer, datasets, downloader, geo, monitoring and runner workflows.

SHYBOX 1.7.4 — Hourly database observations
----------------------------------------------------------------------

Prepared on 26 November 2026. The station and dam workflows read hourly data
from PostgreSQL and write one CSV per active variable and hour. The dam
provider covers reservoir water level and turbine discharge. Both workflows
ship with local SSH tunnel and direct server profiles. The realtime and
history launchers use per-hour locks and write environment reports. See
:doc:`downloader_workflows` for settings, commands and report fields.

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
