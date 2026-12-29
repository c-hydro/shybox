Applications and workflow entry points
======================================

This guide is an index of the runnable applications maintained in
``workflow/``. It groups them by the task they perform and names the matching
settings files where they are shipped. The settings are examples: review their
paths, domain, timestamps, source variables, units and destinations before
running them.

Start with the end-to-end :doc:`runner_workflows` guide if preparing model
forcing and launching HMC or S3M. Use the task guides below for individual
applications.

Choose a case
-------------

A case identifies the domain and its input layout. Set ``DOMAIN_NAME`` to
the case identifier, for example ``vda``, ``cda`` or ``marche``. The
converter examples resolve the JSON tag ``{case}`` from
``DOMAIN_NAME``. Supply the case's ``{case}.dem.txt`` at the terrain path
defined in its settings, then choose the case's source and output roots.

Use the same entry point with different case settings. Where a workflow
needs a distinct JSON per deployment, use a name such as
``settings_{case}.json`` and pass the selected file with
``-settings_file``. The case settings supply the domain inputs and any
provider, dataset or model options.

Running a workflow application
------------------------------

Most conversion, merge, geography, analyzer and dataset-runner applications
read a JSON settings file and an optional reference time. Run from the repository
root in the SHYBOX environment:

.. code-block:: bash

   python workflow/dataset/convert/nwp/app_converter_workflow_hmc_destine_ifs.py \
     -settings_file workflow/dataset/convert/nwp/app_converter_workflow_hmc_destine_ifs.json \
     -time "2026-11-09 10:00"

The reference time and settings are application-specific. Inspect each script's
example invocation and the corresponding JSON before launching; example paths
often refer to a particular domain or operational data layout. The dedicated
guides describe configuration fields and safe preview or dry-run options where
available.

.. _download-observations:

Downloader
----------

Use ``app_downloader_workflow_obs_ws_main.py`` for weather stations and
``app_downloader_workflow_obs_dam_main.py`` for dam observations.

The weather-station and dam downloaders in ``workflow/downloader/``
query PostgreSQL and write one CSV per active variable and hour. Each workflow
includes settings for local SSH forwarding and direct server connections.
Weather-station exports include station metadata and a quality-code column. See
:doc:`downloader_workflows` for the CSV schema, configuration and commands.

.. toctree::
   :maxdepth: 2
   :hidden:

   downloader_workflows

.. _prepare-datasets:

Datasets
--------

.. warning::

   Six historical scripts require the unavailable
   ``shybox.orchestrator_toolkit.old`` module. Use their configurations
   for reference only. They are the DESTINE ICON, HMC IWRN, HMC Italy Water
   updating and S3M Italy Water forcing converters, and the HMC ET and RT
   domain mergers. The Flood-PROOFS ICON converter uses the current adapter.

Choose an application by input and output
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Use the :doc:`dataset application guide <dataset/index>` for runnable commands
and downloadable JSON settings. Start with :doc:`dataset/obs` for station
interpolation, :doc:`dataset/nwp` for forecasts, :doc:`dataset/hmc` for HMC
forcing and section extraction, or :doc:`dataset/s3m` for snow model inputs.

Rainfall from stations to maps
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

After :ref:`external-toolkit-setup`, set the case, time and input paths
listed in the rain script. From the repository root, run

.. code-block:: bash

   python workflow/dataset/convert/obs/app_converter_workflow_obs_point2grid_rain_main.py \
     -settings_file workflow/dataset/convert/obs/app_converter_workflow_obs_point2grid_rain.json \
     -time "2026-12-23 10:00"

The example reads ``weather_stations_rain_YYYYMMDDHH00.csv``, selects the
hour and interpolates nonnegative measurements onto the reference DEM.
GRISO uses fixed correlation and a 30 km radius by default. Check the
resulting ``rain_by_griso_*.tif`` against the reference grid.

Rain and air temperature accept quality codes up to 8. Missing codes leave
observations eligible unless ``code_mandatory`` is true. Embedded codes
take priority over codes matched by station ID. Missing measurements
remain excluded even when the quality code is valid.

.. _vda-air-temperature-from-stations-to-maps:

Air temperature from stations to maps
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Temperature interpolation uses station elevations from the observations or
registry when available. With no valid elevations it uses inverse distance
weighting. If the elevation fit fails, check the warning and the resulting
grid for missing values.

The air-temperature converter reads semicolon-delimited station rows. Each
row uses ``time`` for the observation hour, ``value`` for the temperature,
and ``longitude`` and ``latitude`` for the station location. The example
reads values and optional ``code`` from
``weather_stations_air_temperature_YYYYMMDDHH00.csv`` under a day folder
``YYYY/MM/DD``. Match the source file and directory templates to your
downloader profile.

``read_points_2d`` accepts a list of source columns or a mapping of source
names to output names. It logs missing, renamed and discarded fields.
For each hour, the interpolation uses available station coordinates or
looks them up in the registry for legacy inputs. Codes can be supplied in
the same file or a separate table keyed by station ID. Set
``code_mandatory: true`` in the interpolation step to require a finite
code. Use ``debug_results: true`` to inspect the interpolated grid.

The converter writes one GeoTIFF per hour. The writer uses grid metadata when
available and can derive the raster transform from regularly spaced input
coordinates. Coordinate CRS metadata takes precedence over the WGS 84 default
for an array with geographic longitude and latitude axes.

Merging and rainfall disaggregation
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The merger scripts and JSON files are in ``workflow/dataset/merge/``.
Choose a domain merger to combine spatial tiles or the time merger to
combine periods. The RainFARM script and settings are in
``workflow/dataset/disaggregate/``. It downscales rainfall into ensembles
and requires :ref:`external-toolkit-setup`.

.. list-table:: Dataset merge and disaggregation applications
   :header-rows: 1
   :widths: 37 42 21

   * - Application
     - Operation
     - Example settings
   * - ``app_merger_by_domain_workflow_hmc_et.py``
     - Merge HMC evapotranspiration fields by domain.
     - ``app_merger_by_domain_workflow_hmc_et.json``
   * - ``app_merger_by_domain_workflow_hmc_rt.py``
     - Merge HMC return-time fields by domain.
     - ``app_merger_by_domain_workflow_hmc_rt.json``
   * - ``app_merger_by_domain_workflow_hmc_sm.py``
     - Merge HMC soil-moisture fields by domain.
     - ``app_merger_by_domain_workflow_hmc_sm.json``
   * - ``app_merger_by_domain_workflow_s3m_base_main.py``
     - Merge S3M fields across configured domains.
     - ``app_merger_by_domain_workflow_s3m_base_example.json``
   * - ``app_merger_by_time_workflow_s3m_base_main.py``
     - Merge S3M data across configured times.
     - ``app_merger_by_time_workflow_s3m_base_example.json``
   * - ``app_rfarm_workflow_hmc_icon.py``
     - Create RainFARM rainfall ensembles from ICON input.
     - ``app_rfarm_workflow_hmc_icon.json``

To launch a merger through the Conda environment helper, run

.. code-block:: bash

   cd workflow/dataset/merge
   bash run_merging.sh app_merger_by_time_workflow_s3m_base_main.py \
     -settings_file app_merger_by_time_workflow_s3m_base_example.json

Merge applications require aligned variable names, grids, times and no-data
values. The RainFARM application depends on the optional RFarm integration and
its ancillary configuration. Its implementation is under active development;
review the current workflow status before relying on it operationally.

See :doc:`dataset_execution`, :doc:`dataset_planning` and :doc:`dataset_modes`
for the supported HMC/S3M dataset runners, deterministic/probabilistic
separation, time planning and member output checks.

.. _geography-and-output-analysis:

Geo
---

``workflow/geo/app_geo_workflow_hmc_catchment_main.py`` prepares catchment
geography from a configured reference raster and outlet/section information.
Its example settings are in
``workflow/geo/app_geo_workflow_hmc_catchment_marche.json``. Confirm projection,
grid orientation, pour-point coordinates and expected output layers before
using the result in a model domain. This application does not prepare dynamic
forcing datasets.

Analyzer
--------

``workflow/analyzer/app_analyzer_workflow_hmc_time_series_main_deterministic.py``
joins deterministic HMC output with observations and section data.
``workflow/analyzer/app_analyzer_workflow_hmc_time_series_main_probabilistic.py``
joins configured HMC ensemble members with shared observations. Four example
settings cover JSON and NetCDF output for both modes:

* ``app_analyzer_workflow_hmc_time_series_destine_marche_deterministic_json.json``
* ``app_analyzer_workflow_hmc_time_series_destine_marche_deterministic_netcdf.json``
* ``app_analyzer_workflow_hmc_time_series_destine_marche_probabilistic_json.json``
* ``app_analyzer_workflow_hmc_time_series_destine_marche_probabilistic_netcdf.json``

The JSON settings select source runs, observation registry, variables, output
format and section naming. See :ref:`hmc-time-series-analysis` for the commands,
member configuration and output layouts.

.. _run-hmc-and-s3m:

Runner
------

Dataset preparation entry points:

* ``workflow/runner/datasets/app_runner_workflow_hmc_datasets_main.py`` — HMC
  observed/forecast forcing, including the configured deterministic or
  probabilistic rainfall profile.
* ``workflow/runner/datasets/app_runner_workflow_s3m_datasets_main.py`` — S3M
  deterministic observed and forecast forcing.
* ``workflow/runner/datasets_mode/app_runner_workflow_hmc_datasets_main.py`` —
  HMC deterministic staging with per-member probabilistic updates and a
  reusable workspace cache.

Model execution entry points:

* ``workflow/runner/execution/app_runner_workflow_hmc_base_main.py`` — prepare
  and launch a base HMC run.
* ``workflow/runner/execution/app_runner_workflow_hmc_orchestrator_main.py`` —
  orchestrate HMC member runs from the configured ensemble workflow.
* ``workflow/runner/execution/app_runner_workflow_s3m_base_main.py`` — prepare
  and launch a base S3M run.

Model executables and model-compatible libraries must be provided separately.
Use :doc:`runners` for model/version settings, executable paths, namelist
inspection and launch commands. Use :doc:`dataset_summaries` to check forcing
files before execution.

The parallel dataset script ``app_runner_workflow_hmc_datasets_parallel.py`` in
``workflow/runner/datasets_parallel/`` is an experiment, not a supported
application in this documentation edition. The old S3M domain merger under
``workflow/dataset/merge/old/`` is retained for reference. Historical runner
files under ``apps/runner/`` target the HMC 3.1.6 example. Its
``apps/runner/app.py`` is a legacy Flask form interface, not the current model
runner; do not expose it as an operational service. Use the current
``workflow/`` entry points above for new runs.

.. _monitoring-applications-and-interfaces:

Monitoring
----------

Use ``workflow/monitoring/app_monitoring_report_writer.py`` to create
reports and ``app_monitoring_report_reader.py`` to inspect them.
The :doc:`point-to-grid guide <dataset/obs>` explains how the converters use
the same report format.

The monitoring examples are grouped under ``workflow/monitoring/``:

* ``app_monitoring_lifecycle_example.py`` demonstrates start/heartbeat/finish
  lifecycle records.
* ``app_monitoring_memory_example.py`` samples configured process and host CPU
  and RAM and can make a RAM plot.
* ``app_monitoring_memory_workload.py`` allocates a test buffer and records
  its own memory usage before, during and after the allocation.
* ``app_monitoring_status_demo.py`` creates synthetic run states for Hydrapp;
  ``--resources`` also samples the demo process.
* ``app_monitoring_system_example.py`` runs the system report on configured
  processes and resources.
* ``app_monitoring_system_demo.py`` creates bounded sample data for the native
  system report.
* ``app_monitoring_system_workload.py`` provides the bounded process workload
  used by monitoring examples.

Commands and JSON examples are in :doc:`monitoring`. Hydrapp is the current
browser interface:

.. code-block:: bash

   python -m hydrapp.app --config hydrapp/config.demo.json --port 5050

Open ``http://127.0.0.1:5050`` for the demo dashboard. Read :doc:`hydrapp` for
data locations, page/API routes and production configuration. The older Flask
application under ``web/`` is retained as a legacy interface, not the current
monitoring dashboard.

Standalone workflow APIs
------------------------

Most ``workflow/`` applications compose SHYBOX toolkits through configuration.
For reusable interfaces and import examples, see :doc:`toolkits`. To make a
small custom application, begin with :doc:`configuration`, choose a local data
handler from :doc:`toolkits`, and follow the existing workflow's process list
and settings structure. Copy an example settings file and change it for the
target data; avoid importing implementation code from ``workflow/`` when a
stable toolkit API exists.
