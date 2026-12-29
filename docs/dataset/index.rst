Dataset applications
====================

Choose the input you have and the result you need. Each guide links to the
Python entry points and includes the matching JSON files for download.

.. toctree::
   :maxdepth: 1

   hmc
   nwp
   obs
   s3m

.. list-table:: Choose a conversion
   :header-rows: 1
   :widths: 31 43 26

   * - Starting data
     - Desired output
     - Guide
   * - HMC grids or Italy Water fields
     - Section time series or HMC forcing
     - :doc:`hmc`
   * - IFS or ICON forecasts
     - Valid-time forcing grids
     - :doc:`nwp`
   * - Station CSVs, optionally with snow rasters
     - Hourly maps or observed hydrographs
     - :doc:`obs`
   * - Snow model forcing fields
     - S3M meteorological inputs
     - :doc:`s3m`

Run commands from the repository root in the :doc:`scientific environment
</installation>`. Inspect the environment lookup table and input paths in
each JSON before starting. Use the :ref:`application map <prepare-datasets>`
for merging and rainfall disaggregation. For a sequence of observed and
forecast inputs, see :doc:`/runner_workflows`.
