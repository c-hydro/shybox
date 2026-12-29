"""Produce a monitoring summary using a dashboard or standalone JSON config."""
import argparse
from contextlib import redirect_stdout
import sys
import json
from pathlib import Path

from . import MonitoringCatalog
from .lib_monitoring_common import monitoring_section, resolve_monitoring_config, write_status


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', required=True)
    parser.add_argument('--output', help='Summary JSON file; defaults to stdout')
    parser.add_argument('--date', help='Model initialization date, YYYY-MM-DD')
    args = parser.parse_args()
    path = Path(args.config).resolve()
    config = json.loads(path.read_text())
    # Keep configuration logs separate from the JSON summary.
    with redirect_stdout(sys.stderr):
        config = resolve_monitoring_config(monitoring_section(config, 'monitoring'), path.parent)
    result = MonitoringCatalog(config).summary(date=args.date)
    if args.output:
        write_status(args.output, result)
    else:
        print(json.dumps(result, indent=2, allow_nan=False))


if __name__ == '__main__':
    main()
