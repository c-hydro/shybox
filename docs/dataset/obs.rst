OBS — station observations
==========================

Choose **point to grid** for a map at each observation hour. Choose
**point to time series** for observed hydrographs. Each entry below pairs
the Python script with the JSON file used by ``-settings_file``.

Point-to-grid configurations
----------------------------

.. list-table::
   :header-rows: 1
   :widths: 23 34 43

   * - Observation
     - Application and settings
     - Output
   * - Wind speed
     - `Python source <https://github.com/c-hydro/shybox/blob/main/workflow/dataset/convert/obs/app_converter_workflow_obs_point2grid_wind_speed_main.py>`__ · :download:`JSON settings <../../workflow/dataset/convert/obs/app_converter_workflow_obs_point2grid_wind_speed.json>`
     - ``map_wind_speed_<hour>.tiff``
   * - Relative humidity
     - `Python source <https://github.com/c-hydro/shybox/blob/main/workflow/dataset/convert/obs/app_converter_workflow_obs_point2grid_relative_humidity_main.py>`__ · :download:`JSON settings <../../workflow/dataset/convert/obs/app_converter_workflow_obs_point2grid_relative_humidity.json>`
     - ``map_relative_humidity_<hour>.tiff``
   * - Incoming radiation
     - `Python source <https://github.com/c-hydro/shybox/blob/main/workflow/dataset/convert/obs/app_converter_workflow_obs_point2grid_incoming_radiation_main.py>`__ · :download:`JSON settings <../../workflow/dataset/convert/obs/app_converter_workflow_obs_point2grid_incoming_radiation.json>`
     - ``map_incoming_radiation_<hour>.tiff``
   * - Air temperature
     - `Python source <https://github.com/c-hydro/shybox/blob/main/workflow/dataset/convert/obs/app_converter_workflow_obs_point2grid_airt_main.py>`__ · :download:`JSON settings <../../workflow/dataset/convert/obs/app_converter_workflow_obs_point2grid_airt.json>`
     - ``map_air_temperature_<hour>.tiff``
   * - Rain (GRISO)
     - `Python source <https://github.com/c-hydro/shybox/blob/main/workflow/dataset/convert/obs/app_converter_workflow_obs_point2grid_rain_main.py>`__ · :download:`JSON settings <../../workflow/dataset/convert/obs/app_converter_workflow_obs_point2grid_rain.json>`
     - ``rain_by_griso_<hour>.tif``
   * - Snow height
     - `Python source <https://github.com/c-hydro/shybox/blob/main/workflow/dataset/convert/obs/app_converter_workflow_obs_point2grid_hs_main.py>`__ · :download:`JSON settings <../../workflow/dataset/convert/obs/app_converter_workflow_obs_point2grid_hs.json>`
     - ``snow_data_<hour>.nc``

Run one hour of wind speed
--------------------------

From the repository root, activate the :doc:`scientific environment
</installation>`. This example uses the VDA input layout. Supply your own
terrain and observations or point the paths at an existing case study.

.. code-block:: bash

   export DOMAIN_NAME=vda TIME_RUN="2026-11-29 13:00" TIME_PERIOD=1
   export TIME_START="$TIME_RUN" TIME_END="$TIME_RUN"
   export PATH_APP="$PWD" PYTHONPATH="$PWD:$PYTHONPATH"
   export PATH_GEO="$PWD/dset/case_study_vda/converter_hmc/geo"
   export PATH_SRC="$PWD/dset/case_study_vda/converter_hmc/data/weather_stations"
   export PATH_DST="$PWD/exec/maps" PATH_TMP="$PWD/exec/tmp"
   export PATH_MONITORING_REPORT="$PWD/exec/report" PATH_LOG="$PWD/exec/log"

   obs=workflow/dataset/convert/obs/app_converter_workflow_obs_point2grid
   variable=wind_speed
   python "${obs}_${variable}_main.py" -settings_file "${obs}_${variable}.json" -time "$TIME_RUN"

Check these paths for the example hour.

* Terrain: ``$PATH_GEO/land/vda.dem.txt``.
* Observations: ``$PATH_SRC/2026/11/29/weather_stations_wind_speed_202611291300.csv``.
* Map: ``$PATH_DST/2026/11/29/map_wind_speed_202611291300.tiff``.
* Report: ``$PATH_MONITORING_REPORT/vda/wind_speed/report_obs2map_wind_speed_202611291300.json``.

Use semicolon-separated observations with ``time``, ``value``, ``longitude``
and ``latitude``. Keep station IDs, names, elevations and quality codes
when available. The reader maps ``value`` to ``data``. Set the time bounds
to cover multiple hours and set ``TIME_PERIOD`` to the number of hourly
steps, including both endpoints.

Choose the workflow and input layout
------------------------------------

Set ``variable`` to the corresponding suffix and repeat the Python command.
Inspect the settings before changing domains.

* ``wind_speed`` uses one file per hour and accepts nonnegative values in m/s.
* ``relative_humidity`` accepts 0–100 percent. ``incoming_radiation`` accepts
  nonnegative W/m². Both settings map the data and code inputs to the
  same CSV and read station metadata from its columns.
* ``airt`` uses air temperature and station elevations. Read the
  :ref:`temperature guide <vda-air-temperature-from-stations-to-maps>`
  for elevation handling.
* ``rain`` uses PRISM GRISO with fixed correlation and a 30 km radius.
  Follow :ref:`external-toolkit-setup` first. The original rain workflow
  writes the full grid. Check the terrain mask before aggregating rainfall.

For wind speed, humidity and radiation, set the following fields inside
the interpolation step's ``args`` object to inspect observations and the
result. Use ``"table"``, ``"map"`` or ``"both"`` for the station view.
Set ``debug_data`` and ``debug_results`` to ``false`` for unattended runs.

.. code-block:: json

   {
     "debug_data": "both",
     "debug_results": true,
     "flag_station": true,
     "station_id_name": "station_id",
     "flag_background": false
   }

Enabling ``flag_background`` requests OpenStreetMap tiles for the area
shown. Use WGS84 longitude and latitude. Without tiles the viewer can
still display the stations and their values.

.. _obs-snow-height:

Snow height with ground and satellite observations
--------------------------------------------------

The ``hs`` example combines five static rasters, a daily ground CSV, VIIRS
snow cover and cloud persistence, and an hourly S3M snow-height grid.
The source subdirectories are ``ground``, ``viirs`` and ``s3m``, each with
``YYYY/MM/DD`` folders. Put the terrain and auxiliary rasters directly
under ``PATH_GEO``. With the common environment above, switch cases using

.. code-block:: bash

   export PATH_REPORT="$PATH_MONITORING_REPORT"
   export PATH_GEO="$PWD/dset/case_study_vda/converter_s3m_hs/geo"
   export PATH_SRC="$PWD/dset/case_study_vda/converter_s3m_hs/data"
   export TIME_RUN="2026-01-01 11:00" TIME_PERIOD=1
   export TIME_START="$TIME_RUN" TIME_END="$TIME_RUN"
   python "${obs}_hs_main.py" -settings_file "${obs}_hs.json" -time "$TIME_RUN"

The report lists each distinct input and the NetCDF file once. Verify the
``SNOW_HEIGHT`` variable before using the output.

Point-to-grid conversion reports
--------------------------------

The wind speed, relative humidity, incoming radiation, air temperature, rain
and snow height converters use the top-level ``monitoring.report`` section.
Set ``PATH_MONITORING_REPORT`` for the five :doc:`station launchers </workflows>`.
Wind speed also accepts the older ``PATH_REPORT`` name. Snow height uses
``PATH_REPORT``. Each report goes under ``<report root>/$DOMAIN_NAME/<variable>/``,
independently of ``PATH_DST``. For example,
the wind speed report for 06:00 local time on 29 November 2026 is
``report_obs2map_wind_speed_202611290600.json``.

Rain, air temperature, relative humidity and incoming radiation use
``report_obs2map_<variable>_{file_time_monitoring_report}.json`` and the
``path_monitoring_report`` variable. Wind speed and snow height retain the
``file_time_report`` timestamp tag and ``path_report`` report field.
The variable names are ``wind_speed``, ``relative_humidity``, ``incoming_radiation``,
``air_temperature``, ``rain`` and ``snow_height``. The converter formats the
local run hour with ``%Y%m%d%H00`` and stores the same instant in UTC in
``run_time``. The ``-time`` option overrides ``TIME_RUN``. The start and end
bounds select the hourly maps.

The report checks the reference grids and station files before processing.
Snow height also checks satellite and S3M inputs and records a shared NetCDF
output once per hour. The other converters record hourly GeoTIFFs.
Missing inputs produce a nonzero exit status and allow a retry.
Use ``-f`` to repeat a completed conversion for the same run hour.
Running conversions are skipped. For direct Python calls, omit the report
section or leave the applicable report directory unset in the example configurations to run without file
checks or duplicate suppression. Reports with the old ``report_<date>.json``
name do not suppress a run under the new filename.

The wind speed settings include this report configuration.

.. code-block:: json

   {
     "monitoring": {
       "report": {
         "path": "{path_monitoring_report}/{domain_name}/wind_speed",
         "file_name": "report_obs2map_wind_speed_{file_time_report}.json",
         "force": false,
         "variables": {
           "domain": "{domain_name}",
           "variable": "wind_speed",
           "path_report": "{path_monitoring_report}",
           "time_report": "{time_report}"
         }
       }
     }
   }

Point-to-time-series settings
-----------------------------

Use the observed hydrograph workflow to collect station records into
a time series. Choose the settings matching your registry and basin.

* Marche — `Python source <https://github.com/c-hydro/shybox/blob/main/workflow/dataset/convert/obs/app_converter_workflow_obs_point2ts_main.py>`__ · :download:`JSON settings <../../workflow/dataset/convert/obs/app_converter_workflow_obs_point2ts_marche.json>`
* Po — `Python source <https://github.com/c-hydro/shybox/blob/main/workflow/dataset/convert/obs/app_converter_workflow_obs_point2ts_main.py>`__ · :download:`JSON settings <../../workflow/dataset/convert/obs/app_converter_workflow_obs_point2ts_po.json>`

.. code-block:: bash

   python workflow/dataset/convert/obs/app_converter_workflow_obs_point2ts_main.py \
     -settings_file workflow/dataset/convert/obs/app_converter_workflow_obs_point2ts_marche.json
