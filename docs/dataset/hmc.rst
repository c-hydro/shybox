HMC — forcing and time series
=============================

Use the HMC converters for model-ready forcing or extraction from existing
grids. Start with :doc:`nwp` for forecast products and :doc:`obs` for stations.

Extract time series from HMC grids
----------------------------------

`Python source <https://github.com/c-hydro/shybox/blob/main/workflow/dataset/convert/hmc/app_converter_workflow_hmc_grid2ts_main.py>`__ · :download:`JSON settings <../../workflow/dataset/convert/hmc/app_converter_workflow_hmc_grid2ts_marche.json>`

The Marche example reads a series of compressed HMC forcing grids and a section table. Set the time window and section file, then check the output timestamps and section identifiers. The mode ``many_data_times_to_one_file`` collects multiple times in one output.

.. code-block:: bash

   python workflow/dataset/convert/hmc/app_converter_workflow_hmc_grid2ts_main.py \
     -settings_file workflow/dataset/convert/hmc/app_converter_workflow_hmc_grid2ts_marche.json

Prepare Italy Water forcing
---------------------------

`Python source <https://github.com/c-hydro/shybox/blob/main/workflow/dataset/convert/hmc/app_converter_workflow_hmc_itwater_forcing.py>`__ · :download:`JSON settings <../../workflow/dataset/convert/hmc/app_converter_workflow_hmc_itwater_forcing.json>`

Set the source paths for S3M and bias-corrected data. Match the DEM to the domain and inspect the rainfall, temperature, humidity, radiation and wind fields in the resulting HMC NetCDF grid.

.. code-block:: bash

   python workflow/dataset/convert/hmc/app_converter_workflow_hmc_itwater_forcing.py \
     -settings_file workflow/dataset/convert/hmc/app_converter_workflow_hmc_itwater_forcing.json

Inspect Italy Water updating fields
-----------------------------------

`Python source <https://github.com/c-hydro/shybox/blob/main/workflow/dataset/convert/hmc/app_converter_workflow_hmc_itwater_updating.py>`__ · :download:`JSON settings <../../workflow/dataset/convert/hmc/app_converter_workflow_hmc_itwater_updating.json>`

**Reference only.** This script imports the unavailable ``orchestrator_toolkit.old`` module. Use the JSON to review the update variables and destination layout.

Inspect IWRN forcing
--------------------

`Python source <https://github.com/c-hydro/shybox/blob/main/workflow/dataset/convert/hmc/app_converter_workflow_hmc_iwrn.py>`__ · :download:`JSON settings <../../workflow/dataset/convert/hmc/app_converter_workflow_hmc_iwrn.json>`

**Reference only.** This script imports the unavailable ``orchestrator_toolkit.old`` module. Use the input and output mappings to plan an IWRN conversion.

Run deterministic forcing
-------------------------

Adapt the :download:`forcing settings <../../workflow/runner/datasets/app_runner_workflow_hmc_datasets_forcing_deterministic.json>` to your domain
and available input times. This command starts processing immediately.

.. code-block:: bash

   python -m workflow.runner.datasets.app_runner_workflow_hmc_datasets_main \
     -settings_file workflow/runner/datasets/app_runner_workflow_hmc_datasets_forcing_deterministic.json \
     -time "2026-11-09 10:00"
