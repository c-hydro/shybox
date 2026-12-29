"""Execution and resource monitoring for SHYBOX and Hydrapp."""
import sys

from . import (
    lib_monitoring_lifecycle_catalog, lib_monitoring_lifecycle_handler,
    lib_monitoring_memory_handler, lib_monitoring_memory_io, lib_monitoring_memory_plot,
    lib_monitoring_system_handler,
)
from . import lib_monitoring_common as common
from . import lib_monitoring_lifecycle as execution
from . import lib_monitoring_resources as resources
from . import lib_monitoring_system_adapter as ruler_adapter
from .lib_monitoring_lifecycle import (
    MonitoringExecutionManager, RunMonitor, MonitoringCatalog, analyze_status, inspect_legacy_run, read_status,
)
from .lib_monitoring_report import RunReport, load_variables, read_report, write_report
from .lib_monitoring_resources import MonitoringMemoryManager, MonitoringSystemManager

__all__ = ["MonitoringExecutionManager", "MonitoringMemoryManager", "MonitoringSystemManager",
           "RunMonitor", "RunReport", "load_variables", "read_report", "write_report",
           "MonitoringCatalog", "analyze_status", "inspect_legacy_run", "read_status"]

# Keep existing public imports working without duplicate modules or nested packages.
for _name, _module in {
    "common": common, "common.io": common, "common.configuration": common,
    "lib_monitoring_config": common, "lib_monitoring_io": common,
    "execution": execution, "execution.handler": lib_monitoring_lifecycle_handler,
    "execution.catalog": lib_monitoring_lifecycle_catalog,
    "monitoring_handler": execution, "monitoring_execution_handler": lib_monitoring_lifecycle_handler,
    "lib_monitoring_catalog": lib_monitoring_lifecycle_catalog,
    "resources": resources, "resources.io": lib_monitoring_memory_io, "io": lib_monitoring_memory_io,
    "resources.processes": resources, "resources.plotting": lib_monitoring_memory_plot,
    "lib_monitoring_plot": lib_monitoring_memory_plot, "memory_monitor": resources,
    "monitoring_memory_handler": lib_monitoring_memory_handler,
    "monitoring_system_handler": lib_monitoring_system_handler,
    "resources.ruler": lib_monitoring_system_handler, "resources.ruler.handler": lib_monitoring_system_handler,
    "resources.ruler.adapter": ruler_adapter, "ruler_adapter": ruler_adapter,
}.items():
    _parent, _, _child = _name.rpartition(".")
    _package = sys.modules[__name__ + "." + _parent] if _parent else sys.modules[__name__]
    setattr(_package, _child, _module)
    sys.modules[f"{__name__}.{_name}"] = _module
del _name, _module, _parent, _child, _package, _
