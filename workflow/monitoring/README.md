# Monitoring examples

From the SHYBOX repository root, run this with your SHYBOX Python environment:

```bash
python -m workflow.monitoring.app_monitoring_lifecycle_example \
  -settings_file workflow/monitoring/app_monitoring.example_run.json \
  -time "2026-11-07 12:00"
```

## Choose a settings file

All examples share the lifecycle template's `configuration.priority`,
`configuration.flags` and `configuration.variables`. Edit the procedure
section below inside `configuration`. The resource examples also accept
`configuration.log` for the log path, filename and handlers.

| Procedure | Settings file | Section |
| --- | --- | --- |
| Write a lifecycle record | [app_monitoring.example_run.json](app_monitoring.example_run.json) | `monitoring` |
| Summarize expected runs | [app_monitoring_lifecycle_summary.json](app_monitoring_lifecycle_summary.json) | `monitoring` |
| Allocate and monitor RAM | [app_monitoring_memory_workload.json](app_monitoring_memory_workload.json) | `memory_workload` |
| Sample CPU and RAM | [app_monitoring_memory_example.json](app_monitoring_memory_example.json) | `memory_monitoring` |
| Observe the running Hydrapp status demo | [app_monitoring_memory_demo.json](app_monitoring_memory_demo.json) | `memory_monitoring` |
| Include disk, load and swap in snapshots | [app_monitoring_memory_system.json](app_monitoring_memory_system.json) | `memory_monitoring` |
| Produce system reports or run the bounded demo | [app_monitoring_system_example.json](app_monitoring_system_example.json) | `system_monitoring` |

The memory and system applications use the [shared application setup](../../shybox/monitoring_toolkit/lib_monitoring_application.py).
They accept `--config` as an alias for `-settings_file`. The system applications
accept `-time` or `--time` for report names and write logs to stderr so stdout
contains the JSON report. Previously saved flat settings still work.

## Write lifecycle records

Pass the settings file with `-settings_file`. Edit `configuration.monitoring`
to change the output path, run identity, heartbeat interval, or demo workload.
Relative paths are resolved from the working directory. `-time` overrides
`run_time`, and a `null` `run_time` uses the current UTC time. For an ensemble
record, set `run_mode` and `ensemble` in the JSON.

`configuration.monitoring.path` and `file_name` support placeholders. For
example, `monitoring/{model}` and
`{model}_{time_run:%Y%m%d%H%M}_{execution_id}.json` organize records by model
and initialization time. `model` defaults to `application`, and `time_run`
and `run_time` default to the run timestamp. Set `placeholders` to supply
values such as `{"model": "zzo"}`. Other monitoring settings can be reused as
`{run_name}` or `{run_domain}`. Nested custom values such as
`{"site": {"code": "east"}}` in `placeholders` can be used as `{site.code}` or
`{placeholders.site.code}`. Unresolved placeholders are logged and stay in the
resulting path.

`time_rounding` defaults to `"floor"` (also accepted as `"flat"`). Use `"ceil"`
to round up to the next UTC hour or `null` to keep the original precision.
Rounding applies to the run time in the record and to `time_run` and `run_time`
placeholders. An exact hour stays unchanged with either rounding mode.

If `time_format` is omitted, bare `{time_run}` and `{run_time}` placeholders
use `%Y%m%d%H%M`. Set `time_format` in JSON to change that default or use an
inline format such as `{run_time:%Y-%m-%d}` for a specific placeholder. The
JSON record itself stores the run time in ISO format.

`configuration.log` is optional. Missing `path` and `file_name` default to
`shybox/logs` under the system temporary directory and
`app_monitoring_lifecycle_example.log`. The example logs to the console by default.
Set `handlers` to `["stream", "file"]` to also write a log file.

The `MonitoringExecutionManager` context starts the record and heartbeats,
then saves the final exit code. Success returns 0, an unhandled exception
returns 1, and Ctrl+C records cancellation and returns 130. Replace
`run_application()` with your own code.

This demonstration uses the dashboard's declared HMC identifiers. To view the
record in Hydrapp, set `path` to `exec/monitoring` from the repository root and
open `/monitoring` in the running dashboard. Use a path such as
`/tmp/shybox-monitoring-demo` for isolated demo records. Set `fail` to `true`
to demonstrate a failed execution.

For a subprocess, pass its actual return code to `monitor.finish()`; the success
code in this example applies to a Python application that completed normally.

Create a standalone summary using the existing reader configuration:

```bash
python -m shybox.monitoring_toolkit \
  --config workflow/monitoring/app_monitoring_lifecycle_summary.json \
  --output /tmp/shybox-monitoring-summary.json
```

See [the monitoring guide](../../docs/monitoring.rst) for the record format,
runner configuration and legacy HAT reference files.

## Run-status demo for Hydrapp

```bash
python -m workflow.monitoring.app_monitoring_status_demo --duration 60 --resources
```

Start Hydrapp with `--config hydrapp/config.demo.json`. The demo covers success,
failure, skipped, dry-run, stale, missing and incomplete ensemble runs; the
analyzer heartbeat is live until the script exits. `--resources` samples the demo
process every two seconds and writes a system report, a CPU/RAM resource snapshot,
a daily CSV and RAM figure. The CSV includes process and host CPU percentages
alongside memory statistics. The default script output folders match this demo
configuration, not operational monitoring.

## Test memory usage with a controlled workload

```bash
python -m workflow.monitoring.app_monitoring_memory_workload --memory-mib 1024 --seconds 30
```

The example records its own PID and resident memory before allocating a
buffer, while holding it and after releasing it. The JSON defaults to
1024 MiB for 30 seconds with one sample per second. Edit
`configuration.memory_workload` to change the sampling interval, plotting
and output folder. Inspect `memory.latest.json`, the daily CSV and
`memory.png` under `exec/monitoring_memory_workload/`.

For a separate target process, run
`python -m workflow.monitoring.app_monitoring_system_workload --memory-mib 1024 --seconds 60`.
Use the printed PID with the collector below while the workload is running.
The buffer limit is 4096 MiB or half the available memory at startup,
whichever is smaller. Start with a smaller buffer on a busy machine.

## Process RAM from JSON

```bash
python -m workflow.monitoring.app_monitoring_memory_example \
  -settings_file workflow/monitoring/app_monitoring_memory_example.json --pid 12345 --samples 12 --plot
```

Replace `12345` with your process PID. Without `--pid`, the example selects all
commands containing `HMC_Model_V3_`. JSON also supports an exact `name` or a
`pid`, optional descendants and RSS warning/critical limits in MiB. Files go to
`exec/monitoring_ram`: atomic `memory.latest.json`, daily CSV and optional PNG.
The CSV includes process and host CPU percentages as well as RSS/VMS and host
memory. Zero samples means continuous monitoring until Ctrl+C. Install `psutil`
in the collector environment; plotting requires Matplotlib.

For host/swap memory, disk, load and process reports, use the same command
with `--config workflow/monitoring/app_monitoring_memory_system.json`.

To observe the live status demo by command instead of PID, use
`app_monitoring_memory_demo.json`; it writes to `hydrapp/demo/memory`, which the
Hydrapp demo page reads. Run one collector per output folder. Process RSS may
count shared pages repeatedly; it is distinct from host RAM usage.

## System monitoring

Use `MonitoringSystemManager` to collect process memory, host RAM and swap,
disk usage and system load. It writes workspace files, a combined CSV and PNG
figures. Run the demonstration with its temporary 32 MiB workload:

```bash
python -m workflow.monitoring.app_monitoring_system_demo --output /tmp/shybox-system-demo
```

The demo starts `app_monitoring_system_workload` and cleans up its own child
process when reporting ends. To observe an existing application, copy
`app_monitoring_system_example.json` and set `configuration.system_monitoring.process.name` to a process name or
command substring. Adjust the sampling frequency, duration and report paths.

```bash
python -m workflow.monitoring.app_monitoring_system_example \
  -settings_file workflow/monitoring/app_monitoring_system_example.json
```

The example writes reports under `exec/monitoring_system/` by default.
Use `app_monitoring_memory_system.json` with the memory example when you only
need extra system fields in the snapshot consumed by Hydrapp.

## Pass variables between two algorithms

Run both commands from the same directory with the repository environment.

```bash
MODEL_NAME=hmc python -m workflow.monitoring.app_monitoring_report_writer
python -m workflow.monitoring.app_monitoring_report_reader
```

Both scripts default to [the report settings](app_monitoring_report_example.json).
Use ``--config PATH`` and ``-time "2026-12-28 12:00"`` on both commands to
select another settings file and UTC hour.

The writer converts the settings file's rainfall samples from cm to mm.
The application writes `data/rainfall/rainfall_mm_20261228_12.json` using
`configuration.destination`. The separate `configuration.monitoring.report`
section names the report `reports/rainfall/report_20261228_12.json`.
Its `output_files` lists the converted data file for the reader.
Repeat with ``-f`` to replace a completed run.

The reader requires a completed report. It loads the saved domain and unit,
restores ``MODEL_NAME`` if unset, and sums the samples. Expect **25 mm** in
``summary_report_20261228_12.json`` with the original execution ID.
