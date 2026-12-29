NWP — forecast conversion
=========================

Select a forecast provider before choosing the model cycle. Confirm the
initialization time, valid times, grid extent and accumulated rainfall
intervals. The current IFS and Flood-PROOFS examples use
``many_data_files_to_one_file`` to combine source fields for each output.

Convert DESTINE IFS fields
--------------------------

`Python source <https://github.com/c-hydro/shybox/blob/main/workflow/dataset/convert/nwp/app_converter_workflow_hmc_destine_ifs.py>`__ · :download:`JSON settings <../../workflow/dataset/convert/nwp/app_converter_workflow_hmc_destine_ifs.json>`

Set the forecast source directory and reference terrain. Confirm that the individual NetCDF fields cover the domain before checking the HMC forcing file for each valid hour.

.. code-block:: bash

   python workflow/dataset/convert/nwp/app_converter_workflow_hmc_destine_ifs.py \
     -settings_file workflow/dataset/convert/nwp/app_converter_workflow_hmc_destine_ifs.json

Convert Flood-PROOFS ICON forecasts
-----------------------------------

`Python source <https://github.com/c-hydro/shybox/blob/main/workflow/dataset/convert/nwp/app_converter_workflow_hmc_fp_icon.py>`__ · :download:`JSON settings <../../workflow/dataset/convert/nwp/app_converter_workflow_hmc_fp_icon.json>`

Match the ICON GRIB2 cycle and lead times to your input filenames. Use the case terrain and check the output grid and valid times before launching HMC.

.. code-block:: bash

   python workflow/dataset/convert/nwp/app_converter_workflow_hmc_fp_icon.py \
     -settings_file workflow/dataset/convert/nwp/app_converter_workflow_hmc_fp_icon.json

Inspect the historical DESTINE ICON layout
------------------------------------------

`Python source <https://github.com/c-hydro/shybox/blob/main/workflow/dataset/convert/nwp/app_converter_workflow_hmc_destine_icon.py>`__ · :download:`JSON settings <../../workflow/dataset/convert/nwp/app_converter_workflow_hmc_destine_icon.json>`

**Reference only.** This script imports the unavailable ``orchestrator_toolkit.old`` module. The JSON documents the DESTINE variable mappings. For Flood-PROOFS ICON files use the converter above.
