#!/usr/bin/python3
"""
SHYBOX - Snow HYdro toolBOX - Bounded memory workload for system monitoring

__date__ = '20261228'
__version__ = '1.0.1'
__author__ =
    'Fabio Delogu (fabio.delogu@cimafoundation.org),
     Andrea Libertino (andrea.libertino@cimafoundation.org)'
__library__ = 'shybox'

General command line:
python -m workflow.monitoring.app_monitoring_system_workload --seconds 10

# Version history
# 1.0.1 (2026-12-28) Aligned the application header with the SHYBOX template.
# 1.0.0 (2026-12-23) First release of the system workload in SHYBOX.
"""

# ----------------------------------------------------------------------------------------------------------------------
# libraries
import argparse
from contextlib import contextmanager
import mmap
import os
from pathlib import Path
import time
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# algorithm information
project_name = 'shybox'
alg_name = 'Bounded memory workload for system monitoring'
alg_type = 'Package'
alg_version = '1.0.1'
alg_release = '2026-12-28'
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# estimate the memory available to this process on the host and in Linux control groups
def available_bytes():
    import psutil

    available = psutil.virtual_memory().available
    groups = Path('/proc/self/cgroup')
    if not groups.is_file():
        return available

    for line in groups.read_text().splitlines():
        _, controllers, relative = line.split(':', 2)
        if 'memory' in controllers.split(','):
            root = Path('/sys/fs/cgroup/memory')
            limit, usage = 'memory.limit_in_bytes', 'memory.usage_in_bytes'
        elif not controllers:
            root = Path('/sys/fs/cgroup')
            limit, usage = 'memory.max', 'memory.current'
        else:
            continue

        folder = root / relative.lstrip('/')
        while folder.is_relative_to(root):
            try:
                maximum = (folder / limit).read_text().strip()
                if maximum != 'max':
                    available = min(available, int(maximum) - int((folder / usage).read_text()))
            except FileNotFoundError:
                pass
            folder = folder.parent

    return max(0, available)


# allocate and release the test buffer independently of the monitoring process
@contextmanager
def memory_buffer(memory_mib):

    if type(memory_mib) is not int or not 1 <= memory_mib <= 4096:
        raise ValueError('Memory must be between 1 and 4096 MiB.')

    size = memory_mib * 1024 * 1024
    if size > available_bytes() // 2:
        raise ValueError('Requested buffer exceeds half of currently available memory.')

    # Write one byte per page so the allocation is visible in resident memory.
    with mmap.mmap(-1, size) as memory:
        for offset in range(0, size, mmap.PAGESIZE):
            memory[offset] = 1
        yield size


# example of application
def run_application(seconds, memory_mib=32):

    with memory_buffer(memory_mib) as size:
        print(f'PID {os.getpid()} holding {memory_mib} MiB for {seconds:g} seconds.', flush=True)
        time.sleep(seconds)
        return size
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# script main
def main(argv=None):

    # ------------------------------------------------------------------------------------------------------------------
    ## CONFIGURATION MANAGEMENT
    # limit the lifetime of the test process
    parser = argparse.ArgumentParser(description=alg_name)
    parser.add_argument('--seconds', type=float, default=10)
    parser.add_argument('--memory-mib', type=int, default=32, help='Buffer size in MiB (1 to 4096).')
    args = parser.parse_args(argv)
    if not 0 <= args.seconds <= 60:
        parser.error('--seconds must be between 0 and 60.')

    try:
        return run_application(args.seconds, args.memory_mib)
    except (ValueError, MemoryError, OSError) as exc:
        parser.error(str(exc))
# ----------------------------------------------------------------------------------------------------------------------

# ----------------------------------------------------------------------------------------------------------------------
# call script from external library
if __name__ == '__main__':
    main()
# ----------------------------------------------------------------------------------------------------------------------
