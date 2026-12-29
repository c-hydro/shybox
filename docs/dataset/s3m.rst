S3M — snow model inputs
=======================

Choose the :doc:`dataset runner </dataset_execution>` to prepare operational
forcing from a configured plan. For snow height analysis using ground
observations, VIIRS and S3M grids, use :ref:`obs-snow-height`.

Inspect Italy Water forcing
---------------------------

`Python source <https://github.com/c-hydro/shybox/blob/main/workflow/dataset/convert/s3m/app_converter_workflow_s3m_itwater_forcing.py>`__ · :download:`JSON settings <../../workflow/dataset/convert/s3m/app_converter_workflow_s3m_itwater_forcing.json>`

**Reference only.** This script imports the unavailable ``orchestrator_toolkit.old`` module. Review the geographic reference, source times and destination variables in the example. Its target is an S3M ``MeteoData_*.nc`` file.

Run a configured S3M workflow
------------------------------

Use the :doc:`runner guide </runner_workflows>` to select the S3M settings
for your domain. Check the planned time range and source availability,
then verify the generated NetCDF fields against the model terrain before
starting the simulation.

Adapt the :download:`forcing settings <../../workflow/runner/datasets/app_runner_workflow_s3m_datasets_forcing.json>` to your domain
and available input times. This command starts processing immediately.

.. code-block:: bash

   python -m workflow.runner.datasets.app_runner_workflow_s3m_datasets_main \
     -settings_file workflow/runner/datasets/app_runner_workflow_s3m_datasets_forcing.json \
     -time "2026-11-09 10:00"
