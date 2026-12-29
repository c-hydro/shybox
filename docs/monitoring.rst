Execution monitoring
====================

See the :doc:`OBS configuration guide </dataset/obs>` for per-variable report paths and rerun examples.

.. note::

   Install the optional dependencies described below before using these
   integrations.


The monitoring toolkit adapts HAT ``Analyzer_Execution`` run summaries to SHYBOX.
Explicit JSON lifecycle records replace execution-time inference from output
files. The Flask dashboard publishes these records at ``/monitoring``;
``/api/monitoring`` supplies the same summary as JSON.

Lifecycle example
-----------------

Run the reference application from the repository root with its settings
file and an optional run time.

.. code-block:: bash

   python -m workflow.monitoring.app_monitoring_lifecycle_example \
     -settings_file workflow/monitoring/app_monitoring.example_run.json \
     -time "2026-11-07 12:00"

The application writes a lifecycle record with a heartbeat and final status.
The examples use a common ``configuration`` root with ``priority``, ``flags``
and ``variables``. Select the procedure section within this root.

* ``monitoring`` holds lifecycle settings or the expected-run catalog in
  the separate summary template.
* ``memory_monitoring`` holds process selectors, sampling intervals and output
  paths. Use ``app_monitoring_memory_demo.json`` to observe the running status
  demo, or ``app_monitoring_memory_system.json`` to add system metrics.
* ``system_monitoring`` holds the report algorithm, process, time and output
  settings shared by the system example and bounded demo.

For resource applications, ``configuration.log`` configures the log file
and handlers. Previously saved flat configurations are still supported.
The resource entry points accept both ``-settings_file`` and ``--config``.
For system reports, ``-time`` and ``--time`` select the timestamp
used in output names. Logs go to stderr and the JSON report goes to stdout.

Enable the runner
-----------------

Add ``monitoring`` inside the runner's ``application_execution`` object, beside
``description``, ``executable``, ``library`` and ``info``:

.. code-block:: json

   {
     "monitoring": {
       "enabled": true,
       "folder_name": "/absolute/path/to/shybox/exec/monitoring",
       "run_name": "nwp_icon_marche",
       "application": "hmc",
       "run_domain": "marche",
       "run_mode": "deterministic",
       "heartbeat_seconds": 30
     }
   }

``ExecutionManager`` reads these options automatically; its optional
``monitoring=...`` argument overrides the configuration. Monitoring is disabled
unless explicitly enabled. A missing ``folder_name`` defaults to a ``monitoring``
folder beside the existing execution info file. Writer paths support environment
variables and the runner's settings tags. Use an absolute shared folder when
workers and the dashboard have different working directories.

The existing execution info file, return value and skip rules remain supported.
A monitoring I/O error is logged without replacing the application's outcome.
Executable preparation errors, exceptions, subprocess timeouts and observed exit
codes are recorded. Skipped and dry-run attempts do not claim a process start or
exit code. As with the existing runner, nonempty stderr may fail execution even
when the process exits zero; the monitoring error and exit code show both facts.

Python applications and workers
--------------------------------

Use a monitor within each application or Dask worker function. Construct it on
the worker; do not share a live monitor between processes:

.. code-block:: python

   from shybox.monitoring_toolkit.lib_monitoring_lifecycle import RunMonitor

   def execute_member(member, model_time):
       with RunMonitor(
           "/absolute/path/to/shybox/exec/monitoring",
           run_name="nwp_icon_marche", application="hmc",
           run_time=model_time, run_domain="marche", run_mode="probabilistic",
           ensemble=member, task_id=f"hmc-member-{member}",
       ):
           return compute_member(member)

Normal context completion records success; exceptions record failure and are
re-raised. For subprocesses, call ``start()`` followed by
``finish(process.returncode)``. A nonzero return code must be passed explicitly;
returning an integer from a Python function does not tell the context manager
whether the function failed. Dask is optional: the toolkit does not create a
cluster, submit tasks or connect to the scheduler dashboard.

Record contract
---------------

Each attempt/member receives a unique UUID filename. Records contain
``schema_version``, ``execution_id``, run/application identifiers, optional member
and task IDs, UTC initialization/start/update/finish timestamps, elapsed seconds,
status, exit code, host/PID, error and optional expected-output availability.
JSON files are replaced atomically. Heartbeats continue during quiet subprocess
execution and stop on completion.

Statuses are ``running``, ``succeeded``, ``failed``, ``cancelled``, ``skipped`` and
``dry_run``. The reader derives ``stale`` when a running heartbeat is older than
the configured threshold. Stale does not mean failed: power loss, SIGKILL or
worker loss may prevent the final write. Missing exit codes are never inferred
as zero. ``outputs`` accepts explicit filenames and records their availability
at completion separately from process success. It does not validate file content.

Dashboard and standalone summaries
----------------------------------

``hydrapp/config.json`` includes a ``monitoring`` section. Its ``folder`` must
match the writer folder. Reader paths are relative to the JSON configuration.
Declare applications by ``run_name`` and ``application``; optional ``run_domain``,
``run_mode`` and ``ensemble`` narrow the match. Undeclared executions are omitted.
A missing declared application remains visible even when no status file exists.

``expected_run_time`` optionally requires a particular UTC initialization;
otherwise the latest recorded initialization is selected. ``ensemble_members``
lists required members so a partially completed ensemble is not shown as fully
successful. Each member's newest attempt contributes to the application summary;
older attempts remain in history. Expected runs are declared explicitly, not
inferred from a scheduler. ``stale_seconds`` defaults to 180 and should exceed
the writer heartbeat interval.

The page refreshes every 30 seconds and supports application/date filters.
Dates refer to model initialization in UTC. If initialization is unavailable,
the date filter uses record update time. Malformed records are reported without
hiding valid results.

A standalone example is provided in
``workflow/monitoring/app_monitoring_lifecycle_summary.json``:

.. code-block:: bash

   python -m shybox.monitoring_toolkit \
     --config workflow/monitoring/app_monitoring_lifecycle_summary.json \
     --output /tmp/shybox-monitoring-summary.json

Legacy HAT references
---------------------

``inspect_legacy_run(start_file, output_files)`` reads reference-file modification
times and reports estimated elapsed time and output availability. A declared
application may supply:

.. code-block:: json

   {
     "legacy": {
       "start_file": "/archive/run/marche.info.txt",
       "output_files": ["/archive/run/hydrograph.json"]
     }
   }

When modern execution records are absent, the unfiltered application card shows
legacy availability with unknown process status. No exit code is inferred from
file presence. Legacy reference paths are also relative to the configuration.
Historical dates cannot be reconstructed from one pair of reference paths.

The old HAT source remains untouched. Discharge-threshold analysis continues in
the existing hydrological dashboard; HAT XML/CSV bulletin generation is not
ported by this execution-monitoring integration.

Process RAM and CPU
----------------------

``ProcessMemoryMonitor`` samples per-process CPU percentage, resident memory
(RSS), virtual memory (VMS), observed CPU/RSS peaks, host CPU and host RAM.
Install ``psutil`` in the collector's Python environment; it is listed in the
base Conda environment and the optional ``monitoring`` package dependencies.
``--plot`` also uses Matplotlib.

.. code-block:: bash

   python -m workflow.monitoring.app_monitoring_memory_example \
     -settings_file workflow/monitoring/app_monitoring_memory_example.json \
     --samples 12 --plot

The ``configuration.memory_monitoring`` section contains ``interval_seconds``, ``processes`` and
``output.folder_name``. A target selects exactly one of ``pid`` (integer),
``name`` (exact process name) or ``cmdline_contains`` (case-sensitive substring).
``include_children`` includes descendants, deduplicated within each target.
Use ``--pid 12345`` to override the configured selectors with a known PID.
Name/command selectors can match multiple processes; explicit PIDs are tracked
with creation time so a reused PID is not mistaken for the original process.

``warning_rss_mib`` and ``critical_rss_mib`` classify memory measurements. Units
are MiB (1024 squared bytes). Summed process RSS can count shared pages
repeatedly; it is not a measurement of unique physical RAM. CPU percentages are
measured between samples and summed for selected processes and their descendants,
so a multi-core process group can exceed 100%. The first CPU reading may be zero
while ``psutil`` establishes its measurement interval. Host CPU percentage is a
separate system-wide reading. Missing processes report null measurements, not
zero. Access failures and partial measurements remain visible.

The collector atomically replaces ``memory.latest.json`` and appends to daily
``memory_YYYY-MM-DD.csv`` files. The CSV includes process/host CPU percentages,
process and host memory, process IDs, status and sample time. Run one writer per
output folder. Zero samples means continuous polling until Ctrl+C. The optional
PNG shows process RSS and host RAM use, adapting the supplied HAT system-status
plotting tool. The host RAM percentage uses total minus available RAM, separate
from per-process RSS.

Controlled RAM workload
~~~~~~~~~~~~~~~~~~~~~~~

From the repository root, run the following to hold a 1 GiB buffer for
30 seconds and sample the process by PID.

.. code-block:: bash

   python -m workflow.monitoring.app_monitoring_memory_workload --memory-mib 1024 --seconds 30

The process writes a baseline, samples the allocated buffer every second
and takes a final reading after release. Inspect ``memory.png``, the daily
CSV and ``memory.latest.json`` in ``exec/monitoring_memory_workload/``.
RSS includes the Python runtime. The operating system may page memory out.

Edit ``configuration.memory_workload`` in ``app_monitoring_memory_workload.json``
to adjust the interval, duration, output path and plotting. The buffer must
fit within 4096 MiB and half the available memory at allocation time.
The hold duration is limited to one hour.

Bounded application example
~~~~~~~~~~~~~~~~~~~~~~~~~~~

To monitor a running application from its own process, pass its PID to the
sampler and keep the lifecycle record separate. The demo below samples its own
PID every two seconds for one minute; it writes a lifecycle JSON, resource JSON
and a daily CSV that can be inspected after the run:

.. code-block:: bash

   python -m workflow.monitoring.app_monitoring_status_demo --duration 60 --resources

Open Hydrapp with ``hydrapp/config.demo.json`` to see the live lifecycle record.
The resource CSV contains process CPU/RAM and host CPU/RAM readings. For a separate process to monitor, run
``python -m workflow.monitoring.app_monitoring_system_workload --memory-mib 1024 --seconds 60``
and pass its printed PID to the memory collector in another terminal.

To enable the extra system collectors:

.. code-block:: bash

   python -m workflow.monitoring.app_monitoring_memory_example \
     -settings_file workflow/monitoring/app_monitoring_memory_system.json \
     --pid 12345 --samples 6 --plot

The example enables ``system.enabled``, ``system.disk_paths`` and
``system.process_memory_type`` (``partial`` or ``full``). The snapshot includes
host/swap memory, disk, load and selected-process reports. Per-process
CPU percentages are point-in-time observations, not interval CPU profiling.
Full process memory may require additional permissions.

The toolkit includes the complete Python analysis/reporting implementation from
`c-hydro/ruler <https://github.com/c-hydro/ruler>`_ revision
``6fbbf6303620d1d9036a8176d405a3c66ae1d0bd``. Its MIT licence, copyright and
provenance are retained under ``monitoring_toolkit/SYSTEM_SOURCE.md``. Ruler process-control functions remain explicit APIs; the reporting wrapper
does not invoke them and rejects kill-enabled report configurations. The old file-arrival watchers are not ported
by this resource-monitoring integration.

Hydrapp reads ``monitoring.memory_file`` and optionally ``monitoring.memory_plot``
from its configuration; both are relative to that JSON file. Keep these outputs
in a separate resource folder from lifecycle JSON records. The demo configuration
points to ``hydrapp/demo/memory``. ``/api/monitoring/memory`` provides the latest
snapshot; the monitoring page refreshes it alongside lifecycle status.

Toolkit organization and system reports
--------------------------------------------

All monitoring modules live directly in ``shybox/monitoring_toolkit/``.
The prefixes identify their responsibilities.

.. code-block:: text

   lib_monitoring_common.py       Shared timestamps, JSON and reader configuration
   lib_monitoring_application.py  Example setup, reporting and test workload
   lib_monitoring_lifecycle*.py   Run state, heartbeat and expected-run catalog
   lib_monitoring_memory_*.py     CPU/RAM samples, snapshot reader and plots
   lib_monitoring_system_*.py     System collectors, workspaces, CSV and figures
   lib_monitoring_resources.py    Public resource imports

Use these imports in applications.

.. code-block:: python

   from shybox.monitoring_toolkit.lib_monitoring_lifecycle import RunMonitor, MonitoringCatalog
   from shybox.monitoring_toolkit.lib_monitoring_resources import ProcessMemoryMonitor
   from shybox.monitoring_toolkit.lib_monitoring_system_handler import MonitoringSystemManager, load_system_config

To test a process collector, use the context manager from the repository root.
It starts the example workload, yields its PID and cleans up the child on exit.

.. code-block:: python

   from shybox.monitoring_toolkit.lib_monitoring_application import test_workload

   with test_workload(seconds=10) as pid:
       monitor = ProcessMemoryMonitor({
           "processes": {"demo": {"pid": pid}},
           "interval_seconds": 1,
           "output": {"folder_name": "exec/monitoring_ram"},
       })
       monitor.run(samples=3)

Lifecycle records and resource reports have separate schemas. A resource
sample alone cannot determine whether a model run completed successfully.

In addition to the lightweight snapshot collector, the system monitoring workflow
supports original JSON configurations, process sorting/filtering, scheduled
analysis, workspace chunks, CSV export and process/memory/disk report figures.
It retains the upstream conversion, logging and time utilities. Imports are
package-relative, avoiding collisions with other legacy ``lib_*`` modules.

Run a complete example with a bounded 32 MiB demo process:

.. code-block:: bash

   python -m workflow.monitoring.app_monitoring_system_demo \
     --output /tmp/shybox-system-demo

Or configure the real process name/command substring in
``workflow/monitoring/app_monitoring_system_example.json`` and run:

.. code-block:: bash

   python -m workflow.monitoring.app_monitoring_system_example \
     -settings_file workflow/monitoring/app_monitoring_system_example.json

The example uses ``MonitoringSystemManager`` and writes to
``exec/monitoring_system/``. The demo starts and stops its own workload.
For an existing process, set ``configuration.system_monitoring.process.name``
to a name or command substring.

Within ``process``, ``analysis_time_frequency`` and ``analysis_time_period`` control
the sample cadence and duration. The native engine retains its minimum two-second
cadence and maximum one-hour analysis period. Report paths are relative to the
configuration; placeholders are filled by the Ruler engine. SHYBOX RAM collection
uses the separate ``memory_monitoring`` JSON schema and can select an exact PID.

To export existing workspace files, pass them in a list to
``workspace_to_csv``. The output is sorted by timestamp. Workspace files use
Python pickle, so load only files produced by your own trusted workflow.

.. code-block:: python

   from pathlib import Path
   from shybox.monitoring_toolkit.lib_monitoring_system_handler import workspace_to_csv

   folder = Path("/tmp/shybox-system-demo")
   files = sorted(folder.glob("system_*.workspace"))
   workspace_to_csv(files, folder / "history.csv")

Local integration changes preserve the MIT licence and are recorded in
``SYSTEM_SOURCE.md``: import isolation, process-exit races, direct psutil
host memory, UTC report sampling, current pandas indexing, multi-day time limits,
figure cleanup and configured CSV separators. Importing the workload
module does not start a background process.

Prevent duplicate procedure runs
--------------------------------

Use a separate report directory per procedure outside the lifecycle catalog.
Give every worker the same logical run time and shared path. By default the
UTC hour identifies the run, for example ``report_20261228_12.json``.
Use ``file_name="report_%Y%m%d_%H%M.json"`` for minute resolution.

.. code-block:: python

   from shutil import copyfile
   from shybox.monitoring_toolkit import RunReport

   source = "/data/input/grid.nc"
   destination = "/data/output/grid.nc"
   report = RunReport(
       "/data/reports/copy_grid", run_time="2026-12-28T12:00:00Z",
       file_name="report_%Y%m%d_%H.json",
       variables={"domain": "marche"}, environment=["MODEL_NAME"],
   )
   if report.open(input_files=[source]):
       try:
           copyfile(source, destination)
       except BaseException as exc:
           report.close(error=exc)
           raise
       result = report.close(output_files=[destination])
   else:
       result = report.record

   # A downstream process can reconstruct the same report and call read().
   saved = report.read()
   if saved and saved["execution"] == "done":
       input_path = saved["output_files"][0]

Open writes ``running`` before the application starts. Only close a report
when ``open()`` returned ``True``. On success, ``close()`` checks the
destinations and saves the current ``report.variables`` and selected environment
values. The shortcut ``report.run(copyfile, source, destination)`` handles
execution and exceptions without file checks. Pass expected paths to
``open(input_files=...)`` and ``close(output_files=...)`` to check files.
Include every expected output, even if the application failed to create it.

A saved ``running`` or ``done`` skips the call and leaves the JSON unchanged,
even if files were later removed. Missing source files prevent the call and
set ``input_not_available``. After a normal return, missing destinations set
``output_not_available``. Otherwise the result is ``done``. Checks require
regular files and do not verify freshness or content. Exceptions set ``failed``
and propagate. For subprocesses use ``subprocess.run`` with ``check=True``.
All three unsuccessful states allow a retry on the next call.

Only explicitly selected environment values are saved in plain text. Exclude
secrets. The report uses a persistent sibling lock file and requires a shared
filesystem supporting POSIX flock and atomic replacement. If a worker is killed
and leaves ``running``, confirm it has stopped before archiving the JSON to
allow a retry. Leave the lock file in place.

Force a completed run
~~~~~~~~~~~~~~~~~~~~~

To enable reports in the lifecycle example, add this entry inside
``configuration.monitoring`` in the settings file. Without ``report``
the example continues to execute on every invocation.

.. code-block:: json

   {
     "report": {
       "path": "reports/copy_grid",
       "force": false
     }
   }

Use the same run time and add ``-f`` for a single rerun.

.. code-block:: bash

   python -m workflow.monitoring.app_monitoring_lifecycle_example \
     -settings_file settings.json -time "2026-12-28 12:00" -f

Set ``"force": true`` in ``report`` to repeat completed runs on every
invocation, or pass ``force=True`` to ``RunReport`` in Python. A forced
attempt replaces the previous report. It still skips ``running`` and checks
all source and destination files.

Reuse variables in another algorithm
````````````````````````````````````

Import the helpers from ``shybox.monitoring_toolkit``. Pass the exact JSON
file path. A procedure managed by ``RunReport.run`` already writes this file.
For a standalone producer, publish a completed report after successful work.

.. code-block:: python

   from shybox.monitoring_toolkit import write_report

   path = "reports/grid/report_20261228_12.json"
   write_report(path, {
       "execution": "done",
       "variables": {"domain": "marche", "members": [1, 2]},
       "environment": {"MODEL_NAME": "hmc"},
   })

The consumer can inspect any status with ``read_report(path)``. To use only
completed results, pass ``require_done=True`` or use ``load_variables``.

.. code-block:: python

   from shybox.monitoring_toolkit import load_variables, read_report

   path = "reports/grid/report_20261228_12.json"
   report = read_report(path, require_done=True)
   domain = report["variables"]["domain"]
   parameters = load_variables(path, environment=["MODEL_NAME"])
   members = parameters["members"]

The loader returns a dictionary and leaves the process environment unchanged
by default. Only request names from trusted reports. Missing or null values
are ignored. Existing environment values take precedence unless you pass
``overwrite=True``. A missing file raises ``FileNotFoundError`` and requiring
completion raises ``RuntimeError`` for any state other than ``done``.

``write_report`` replaces an existing non-running report atomically. Use
``RunReport.run`` to manage running states, skip rules and retries.
