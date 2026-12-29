"""Include SHYBOX runtime metadata in wheels built by setuptools."""
from pathlib import Path

from setuptools import setup
from setuptools.command.build_py import build_py


class BuildPy(build_py):
    def run(self):
        super().run()
        if not self.editable_mode:
            self.copy_file("pyproject.toml", str(Path(self.build_lib) / "shybox" / "_project.toml"))


setup(cmdclass={"build_py": BuildPy})
