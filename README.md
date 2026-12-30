# SHYBOX — Snow and Hydrologic Modeling Toolbox

[![Version 1.7.8](https://img.shields.io/badge/version-1.7.8-blue)](pyproject.toml)
[![Documentation Status](https://readthedocs.org/projects/shybox/badge/?version=latest)](https://shybox.readthedocs.io/en/latest/)
[![Documentation build](https://github.com/c-hydro/shybox/actions/workflows/docs.yml/badge.svg?branch=main)](https://github.com/c-hydro/shybox/actions/workflows/docs.yml)
[![License](https://img.shields.io/badge/license-EUPL--1.2-blue.svg)](LICENSE)
[![Python](https://img.shields.io/badge/environment-Python%203.12-blue)](requirements_shybox_base.yaml)
[![Citation](https://img.shields.io/badge/cite-CITATION.cff-004070)](CITATION.cff)

**SHYBOX** (Snow and HYdrologic toolBOX) connects environmental data, hydrological and snow models, and the analysis of their results. Developed by the **CIMA Research Foundation**, it provides a shared Python framework for research and operational forecasting, including workflows used in Flood-PROOFS systems.

![Flood-PROOFS, Continuum and S3M](docs/_static/images/Loghi_FP_Continuum_S3M.png)

SHYBOX brings the stages of a modeling application into a consistent workflow: prepare observations and weather forecasts, organize model inputs, configure and run simulations, then analyze, display and monitor their outputs. Reusable components handle configuration, datasets, time, logging and processing orchestration.

## Release 1.7.8

[Download SHYBOX 1.7.8 with Bash launchers and JSON settings](https://github.com/c-hydro/shybox/releases/download/main/1.7.8/shybox-1.7.8.zip)
or read the [release notes](https://github.com/c-hydro/shybox/releases/tag/main/1.7.8).

Find the five converter scripts and their settings in
[`workflow/dataset/convert/obs/`](workflow/dataset/convert/obs/) and the two
downloader scripts and profiles in [`workflow/downloader/`](workflow/downloader/).
The ZIP contains regular files for all JSON profiles. Use `--settings-file`
to select a bundled profile instead of the default server configuration.

The [station launcher guide](docs/workflows.rst) covers the WS and DAM
downloaders and five hourly converters. Use `--dry-run` to check paths.
An existing readable destination `.env` skips execution even after failure.
Use `--force` to retry. Set `PATH_MONITORING_REPORT` for converter JSON reports.

Choose a dataset workflow by task.

| Task | Guide | Applications |
| --- | --- | --- |
| Prepare HMC forcing or extract section time series | [HMC](docs/dataset/hmc.rst) | [hmc/](workflow/dataset/convert/hmc/) |
| Convert weather forecasts to forcing | [NWP](docs/dataset/nwp.rst) | [nwp/](workflow/dataset/convert/nwp/) |
| Interpolate station data or build hydrographs | [OBS](docs/dataset/obs.rst) | [obs/](workflow/dataset/convert/obs/) |
| Prepare snow model inputs | [S3M](docs/dataset/s3m.rst) | [s3m/](workflow/dataset/convert/s3m/) |

Use Python 3.10 or later and install `python -m pip install ".[points,monitoring]"`
for station grids and monitoring. The wheel includes runtime metadata and
HMC templates. Read the [migration notes](docs/releases.rst) for adapter
imports and NumPy return types.

To fetch PRISM and RFarm into `shybox/external_toolkit/`, clone with
`git clone --recurse-submodules https://github.com/c-hydro/shybox.git`
or run `git submodule update --init --recursive` in an existing checkout.
See [installation](docs/installation.rst) and the [changelog](CHANGELOG).

Runner examples are in [`workflow/runner/execution/`](workflow/runner/execution/)
and dataset preparation examples in [`workflow/runner/datasets/`](workflow/runner/datasets/).
Follow the [Runner workflows guide](docs/runner_workflows.rst) for environment
setup, forcing preparation, summary verification and model launch examples.
Legacy HMC training material is organized under [`labs/hmc/`](labs/hmc/);
see the [import notes](labs/hmc/IMPORT.rst) before using it. Create a separate
JupyterLab environment with `./setup_shybox_jupyter.sh --python python3.11`,
then open the labs with `./run_shybox_jupyter.sh` ([details](labs/README.rst)).

## Workflows

| Workflow | Entry points | Purpose |
| --- | --- | --- |
| Analyzer | [`workflow/analyzer/`](workflow/analyzer/) | Compare deterministic or ensemble HMC output with observations and export section time series. |
| Datasets | [`workflow/dataset/`](workflow/dataset/) | Convert and merge inputs, disaggregate rainfall, and interpolate observations to grids. |
| Downloader | [`workflow/downloader/`](workflow/downloader/) | Export hourly weather-station and dam observations from PostgreSQL. |
| Geo | [`workflow/geo/`](workflow/geo/) | Prepare catchment geography from a reference raster and outlet locations. |
| Monitoring | [`workflow/monitoring/`](workflow/monitoring/) | Record run status and sample process and host resource use. |
| Runner | [`workflow/runner/`](workflow/runner/) | Prepare model forcing and configure and launch HMC or S3M. |

Set `DOMAIN_NAME` to select a case, such as `vda`, `cda` or `marche`. The
observation converter settings use it to fill `{case}` in input names.

See the [workflow guide](https://shybox.readthedocs.io/en/latest/applications.html)
for settings, entry points, and links to the individual guides.

## Models

| Model | Scientific focus | Presentation |
| --- | --- | --- |
| **HMC / Continuum** — Hydrological Model Continuum | Catchment water and energy balances, runoff generation and river discharge, supporting flood forecasting and water-resource studies. | [Appendix A: HMC / Continuum](https://shybox.readthedocs.io/en/latest/appendix_hmc.html) |
| **S3M** — Snow Multidata Mapping and Modeling | Seasonal snow and glacier evolution, stored water and meltwater contributions to hydrological applications. | [Appendix B: S3M](https://shybox.readthedocs.io/en/latest/appendix_s3m.html) |

The numerical models, their executables and domain datasets are maintained separately from the SHYBOX workflow toolbox. The appendices introduce their scientific concepts and references; the user guide explains their use with SHYBOX.

## Documentation

**[Read the Docs](https://shybox.readthedocs.io/en/latest/)** is the home for algorithm descriptions, installation instructions, configuration, operating procedures, examples and development guidance.

| Topic | Guide |
| --- | --- |
| Project structure and components | [Overview](https://shybox.readthedocs.io/en/latest/overview.html) |
| Installation and first application | [Installation](https://shybox.readthedocs.io/en/latest/installation.html) · [Quickstart](https://shybox.readthedocs.io/en/latest/quickstart.html) |
| Configuration and processing | [Configuration](https://shybox.readthedocs.io/en/latest/configuration.html) · [Workflows and analysis](https://shybox.readthedocs.io/en/latest/workflows.html) |
| Observation downloads | [Hourly observation downloader](https://shybox.readthedocs.io/en/latest/downloader_workflows.html) |
| Dataset planning and preparation | [Dataset planning](https://shybox.readthedocs.io/en/latest/dataset_planning.html) · [Runner execution](https://shybox.readthedocs.io/en/latest/dataset_execution.html) · [Member summaries](https://shybox.readthedocs.io/en/latest/dataset_summaries.html) |
| HMC/S3M execution | [Model runners](https://shybox.readthedocs.io/en/latest/runners.html) |
| Viewing and monitoring | [Hydrapp](https://shybox.readthedocs.io/en/latest/hydrapp.html) · [Monitoring](https://shybox.readthedocs.io/en/latest/monitoring.html) |
| Development and releases | [Development](https://shybox.readthedocs.io/en/latest/development.html) · [Releases](https://shybox.readthedocs.io/en/latest/releases.html) |

Documentation sources and illustrations are maintained in [`docs/`](docs/). Model illustrations are grouped under `docs/_static/images/models/` and bundled with the documentation.

## Project and community

SHYBOX is developed for reproducible environmental modeling and operational hydrometeorological applications. It can use inputs from **[SHYDATA](https://github.com/c-hydro/shydata)** or other observational, forecast and geographic data sources.

- [Source code](https://github.com/c-hydro/shybox)
- [Report an issue](https://github.com/c-hydro/shybox/issues)
- [CIMA Research Foundation](https://www.cimafoundation.org/)
- [Change history](CHANGELOG)

## Citation

Use the metadata in [`CITATION.cff`](CITATION.cff) to cite this version of SHYBOX.
GitHub also provides a “Cite this repository” option. Scientific model references
are listed in the documentation appendices.

## License

SHYBOX is distributed under the [European Union Public Licence v1.2 (EUPL-1.2)](LICENSE). Model software and third-party components retain their own licences and attribution; model references and figure credits are included in the documentation.
