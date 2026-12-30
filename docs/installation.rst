Installation
============

Download the station workflows
------------------------------

Download the `SHYBOX 1.7.8 ZIP <https://github.com/c-hydro/shybox/releases/download/main/1.7.8/shybox-1.7.8.zip>`_
and extract it before installing. This archive stores JSON aliases as
regular files for systems without symbolic link support. The wheel contains
only the Python library. Obtain external models and case data separately.

From the extracted directory, preview a conversion without creating run files.

.. code-block:: bash

   obs=workflow/dataset/convert/obs
   bash "$obs/exec_converter_workflow_obs_point2grid_rain.sh" --dry-run \
     --settings-file "$obs/app_converter_workflow_obs_point2grid_rain_vda.json" realtime 0

See :doc:`workflows` for deployment paths and :doc:`downloader_workflows`
for the WS and DAM scripts under ``workflow/downloader/``.

Install the Python library from this checkout
---------------------------------------------

Use a virtual environment and run these commands from the repository root.
The package requires Python 3.10 or later. Python 3.12 is the tested version.

For GRIB forecasts and S3M forcing, the release tests passed with pandas
2.3.3 and xarray 2025.10.1. Six checks failed with pandas 3.0.5 and
xarray 2026.7.0 on both SHYBOX 1.7.6 and 1.7.7.

.. code-block:: bash

   python3.12 -m venv .venv
   source .venv/bin/activate
   python -m pip install .
   python -m pip check
   python -c "import shybox; print(shybox.__version__)"

Select optional dependencies for the features you need.

.. code-block:: bash

   python -m pip install ".[monitoring,points,downloader]"

* ``monitoring`` adds process sampling and plotting.
* ``points`` adds raster I/O and resampling for station interpolation.
* ``downloader`` adds PostgreSQL access through psycopg.

The wheel contains the ``shybox`` library. Run the examples and their JSON
settings from the source checkout. The bounded monitoring demo launches a
child from ``workflow.monitoring``, so run it from the repository root.
Install external models such as PRISM separately. Use the Conda environment
below for the full GIS toolchain, including the GDAL Python bindings.

Scientific environment
----------------------

Use Linux and the supplied Conda setup for the scientific and GIS libraries.
The environment files target **Python 3.12**. Use this version for the workflow examples.

.. code-block:: bash

   git clone https://github.com/c-hydro/shybox.git
   cd shybox
   git switch main
   bash setup_shybox_base.sh
   source ./conda/shybox_base_settings
   export PYTHONPATH="$PWD${PYTHONPATH:+:$PYTHONPATH}"

The ``main`` branch supplies the published documentation and maintained code.
Development-preview chapters describe additional unreleased local work. Pin a
known branch or commit for reproducible runs. The setup script
creates or updates the ``shybox_base_libraries`` environment and writes an
activation helper inside the repository-local ``conda/`` directory.

Check the selected interpreter:

.. code-block:: bash

   python --version
   python -c "import shybox; print(shybox.__version__)"

The base YAML includes NumPy, SciPy, pandas, xarray, NetCDF, GDAL, rasterio,
cfgrib, spatial resampling dependencies and Psycopg for PostgreSQL observation downloads. The short dependency list in
``pyproject.toml`` does not describe the complete workflow environment.

Geographic processing
---------------------

For the geographic environment, including ``pysheds``:

.. code-block:: bash

   bash setup_shybox_geo.sh
   source ./conda/shybox_geo_settings
   export PYTHONPATH="$PWD${PYTHONPATH:+:$PYTHONPATH}"

Source activation helpers from the repository root because they contain
relative paths. For a custom installation prefix, inspect the arguments in
the setup scripts before running them.

Optional external libraries
---------------------------

RFarm and PRISM are configured under ``tool.shybox.external_toolkits`` in
``pyproject.toml``. Their source trees and additional dependencies are maintained
separately. Locating a library is distinct from validating that all of its
runtime dependencies are installed.

The rain launcher adds ``shybox/external_toolkit/prism/src`` to ``PYTHONPATH``
when the local PRISM source is available. Otherwise install PRISM in the
selected Python environment. Use the same environment for GDAL and its
PROJ database. If a global ``PROJ_DATA`` points at an incompatible database,
set it to ``$CONDA_PREFIX/share/proj`` after activation.

RFarm imports Cartopy while loading its model helpers. If your chosen branch's
environment definition does not include it, install it in the environment
that runs the workflow:

.. code-block:: bash

   conda install -n shybox_base_libraries -c conda-forge cartopy

Documentation environment
-------------------------

Documentation has its own small dependency file. It does not require the
scientific environment or model executables. See :doc:`development` for the
build command and :doc:`publishing` for Read the Docs setup.


.. _external-toolkit-setup:

External toolkits for rainfall workflows
----------------------------------------

For a new checkout with both toolkits, replace the plain clone above with

.. code-block:: bash

   git clone --recurse-submodules https://github.com/c-hydro/shybox.git
   cd shybox

For an existing Git checkout, run the following after switching releases.

.. code-block:: bash

   git submodule update --init --recursive

Alternatively, fetch both during base environment setup with
``SHYBOX_WITH_EXTERNAL=1 bash setup_shybox_base.sh``. The default setup
leaves submodules alone. Git checks out the pinned sources in
``shybox/external_toolkit/prism`` for GRISO rainfall interpolation and
``shybox/external_toolkit/rfarm`` for rainfall disaggregation. Keep the
SHYBOX environment active for their scientific dependencies. Check the
revisions with ``git submodule status``. An initial minus sign indicates
a missing checkout.

A source ZIP or a plain pip installation does not initialize submodules.
Use a recursive Git clone for the complete source layout. If you already
have independent clones in those directories, keep your local changes
and use a fresh checkout for the release.
