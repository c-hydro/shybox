"""Tests for the local dataset merger launcher."""

import os
from pathlib import Path
import shutil
import subprocess
from tempfile import TemporaryDirectory
import unittest


class TestMergeLauncher(unittest.TestCase):
    def setUp(self):
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        merge = self.root / 'workflow/dataset/merge'
        merge.mkdir(parents=True)
        source = Path(__file__).resolve().parents[2] / 'workflow/dataset/merge/run_merging.sh'
        self.launcher = merge / source.name
        shutil.copyfile(source, self.launcher)
        self.merger = merge / 'app_merger_by_domain_workflow_hmc_sm.py'
        self.merger.touch()
        self.conda_root = self.root / 'custom conda'
        self.env_prefix = self.conda_root / 'envs/test_merge'
        self.log = self.root / 'calls'

        fake_conda = self.root / 'fake_conda'
        fake_conda.write_text(
            '#!/bin/bash\n'
            'set -eu\n'
            '[[ "$1 $2 $3" == "run --no-capture-output --prefix" && "$4" == "$TEST_PREFIX" ]]\n'
            'shift 4\n'
            '[[ "$1 $2" == "python -B" ]]\n'
            'shift 2\n'
            'if [[ "$1" == -c ]]; then\n'
            '    printf "probe\\n" >> "$TEST_LOG"\n'
            '    [[ -f "$TEST_PREFIX/ready" ]]\n'
            'else\n'
            '    printf "%s\\n" "$@" >> "$TEST_LOG"\n'
            '    exit "${TEST_MERGER_EXIT:-0}"\n'
            'fi\n'
        )
        fake_conda.chmod(0o755)
        (self.root / 'setup_shybox_base.sh').write_text(
            'set -eu\n'
            'printf "setup\\n" >> "$TEST_LOG"\n'
            '[[ "$CONDA_ENVS_PATH" == "$2/envs" && "$TEST_PREFIX" == "$2/envs/$4" ]]\n'
            'mkdir -p "$2/bin" "$TEST_PREFIX/bin"\n'
            'cp "$TEST_ROOT/fake_conda" "$2/bin/conda"\n'
            'touch "$TEST_PREFIX/bin/python"\n'
            'chmod +x "$TEST_PREFIX/bin/python"\n'
            'if [[ "${TEST_SETUP_UNHEALTHY:-0}" == 0 ]]; then touch "$TEST_PREFIX/ready"; fi\n'
        )
        self.env = dict(os.environ, SHYBOX_CONDA_ROOT=str(self.conda_root), SHYBOX_CONDA_ENV='test_merge',
                        TEST_LOG=str(self.log), TEST_ROOT=str(self.root), TEST_PREFIX=str(self.env_prefix))

    def run_launcher(self, *args, **overrides):
        return subprocess.run(['bash', str(self.launcher), *args], cwd=self.root,
                              env=self.env | overrides, capture_output=True, text=True, timeout=15)

    def test_installs_once_and_reuses_environment(self):
        for _ in range(2):
            result = self.run_launcher(self.merger.name, '-time', '2026-11-29 13:00')
            self.assertEqual(result.returncode, 0, result.stderr)
        run = ['probe', str(self.merger), '-time', '2026-11-29 13:00']
        self.assertEqual(self.log.read_text().splitlines(), ['setup', *run, *run])

    def test_repairs_environment_and_preserves_merger_exit_status(self):
        self.assertEqual(self.run_launcher(self.merger.name).returncode, 0)
        (self.env_prefix / 'ready').unlink()
        self.log.unlink()
        result = self.run_launcher(self.merger.name, TEST_MERGER_EXIT='7')
        self.assertEqual(result.returncode, 7, result.stderr)
        self.assertEqual(self.log.read_text().splitlines(), ['probe', 'probe', 'setup', 'probe', str(self.merger)])

    def test_skips_merger_when_environment_remains_unhealthy(self):
        result = self.run_launcher(self.merger.name, TEST_SETUP_UNHEALTHY='1')
        self.assertEqual(result.returncode, 1)
        self.assertIn('environment is unavailable', result.stderr)
        self.assertEqual(self.log.read_text().splitlines(), ['setup', 'probe'])
