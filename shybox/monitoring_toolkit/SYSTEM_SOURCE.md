# Ruler integration provenance

Upstream: https://github.com/c-hydro/ruler
Revision: `6fbbf6303620d1d9036a8176d405a3c66ae1d0bd` (2026-11-07 import).
Copyright (c) 2023 CIMA Research Foundation, Department of Hydrology and Hydraulics.
Upstream MIT licence and author/change records are retained in `SYSTEM_LICENSE.rst`,
`SYSTEM_AUTHORS.rst` and `SYSTEM_CHANGELOG.rst`.

The flat `lib_monitoring_system_*` modules retain the analysis, reporting and
plotting engine. The SHYBOX workflows replace the upstream standalone driver,
logging setup and workload loop. Use `workspace_to_csv` with an explicit list
of trusted workspace files for CSV export. SHYBOX integrates the driver through
`MonitoringSystemManager` (formerly `RulerMonitor`) and the resource sampler through
`collect_ruler_report`. The engine logger uses the SHYBOX name `monitoring_system`.
Local compatibility fixes cover process-exit races, system memory collection,
headless figure cleanup, current pandas/NumPy APIs, and report separators.
Use the [monitoring workflow templates](../../workflow/monitoring/README.md)
for portable configurations.

Execution status monitoring is independent of Ruler resource reporting.
Process-control functions remain explicit operations and are not invoked by
monitoring or Hydrapp. The resource report wrapper refuses kill-enabled configs.
