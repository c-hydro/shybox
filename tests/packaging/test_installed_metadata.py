"""Check the SHYBOX wheel outside its source tree without downloading dependencies."""

import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from zipfile import ZipFile

try:
    import tomllib
except ImportError:
    import tomli as tomllib


class TestInstalledMetadata(unittest.TestCase):
    def test_wheel_has_runtime_configuration_and_assets(self):
        repo = Path(__file__).resolve().parents[2]
        project = tomllib.loads((repo / 'pyproject.toml').read_text())
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            subprocess.run(
                [sys.executable, '-m', 'pip', 'wheel', '--no-deps', '--no-index',
                 '--no-build-isolation', '--wheel-dir', folder, str(repo)],
                cwd=root, check=True, stdout=subprocess.PIPE)
            wheel, = root.glob('shybox-*.whl')
            with ZipFile(wheel) as archive:
                archive.extractall(root / 'installed')
            package = root / 'installed/shybox'
            self.assertTrue((package / 'monitoring_toolkit/SYSTEM_LICENSE.rst').is_file())
            for template in (repo / 'shybox/runner_toolkit/namelist').glob('hmc.template.info.*.txt'):
                self.assertTrue((package / 'runner_toolkit/namelist' / template.name).is_file())

            code = """
import importlib.metadata
import shybox
from shybox.external_toolkit.lib_external_toolkit import get_external_config
print(shybox.__version__, importlib.metadata.version('shybox'), shybox.__build_date__)
print(get_external_config('prism')['repository'])
"""
            result = subprocess.run(
                [sys.executable, '-B', '-c', code], cwd=root,
                env={**os.environ, 'PYTHONPATH': str(root / 'installed')},
                check=True, capture_output=True, text=True)
            version = project['project']['version']
            settings = project['tool']['shybox']
            self.assertEqual(result.stdout.splitlines(), [
                f"{version} {version} {settings['build_date']}",
                settings['external_toolkits']['prism']['repository'],
            ])
