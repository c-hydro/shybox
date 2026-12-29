# Monitoring toolkit

All modules live in this directory. The [workflow examples](../../workflow/monitoring/README.md)
provide runnable applications and JSON settings.

| Module | Responsibility |
| --- | --- |
| `lib_monitoring_common.py` | Read and write JSON records, normalize timestamps and resolve configuration paths |
| `lib_monitoring_application.py` | Set up example applications and run a temporary test workload |
| `lib_monitoring_lifecycle*.py` | Start, heartbeat, finish and summarize expected runs |
| `lib_monitoring_memory_*.py` | Sample process and host CPU and RAM, read snapshots and plot history |
| `lib_monitoring_system_*.py` | Collect system metrics and build workspaces, CSV reports and figures |
| `lib_monitoring_resources.py` | Export resource managers and readers |

```python
from shybox.monitoring_toolkit.lib_monitoring_lifecycle import RunMonitor, MonitoringCatalog
from shybox.monitoring_toolkit.lib_monitoring_resources import ProcessMemoryMonitor, read_memory_snapshot
from shybox.monitoring_toolkit.lib_monitoring_system_handler import MonitoringSystemManager, load_system_config
from shybox.monitoring_toolkit.lib_monitoring_application import test_workload
```

From the repository root, use `with test_workload(seconds=10) as pid:` to
obtain an exact PID for resource sampling. The context manager stops its own
child on exit. The first process CPU reading can be zero while psutil
establishes its sampling interval. Store lifecycle records and resource
snapshots in separate folders for Hydrapp.

Run the complete system demo with a bounded workload:

```bash
python -m workflow.monitoring.app_monitoring_system_demo --output /tmp/shybox-system-demo
```

See the [monitoring guide](../../docs/monitoring.rst) and
[system engine provenance](SYSTEM_SOURCE.md).
