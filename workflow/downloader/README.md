# Observation downloaders

The weather-station and dam workflows query PostgreSQL and write
hourly CSVs.

| Workflow | Launcher | Python module |
| --- | --- | --- |
| Weather stations | `exec_downloader_workflow_obs_ws.sh` | `app_downloader_workflow_obs_ws_main.py` |
| Dams | `exec_downloader_workflow_obs_dam.sh` | `app_downloader_workflow_obs_dam_main.py` |

Each workflow has a `_local.json` profile for an SSH tunnel and a
`_server.json` profile for direct PostgreSQL access. The dam profiles enable
reservoir water level and turbine discharge. The weather-station profiles enable rain,
temperature, humidity, wind, snow and radiation. Discharge and soil
saturation are available as optional weather-station variables.

See the [hourly observation downloader guide](../../docs/downloader_workflows.rst)
for connection settings, deployment paths, realtime and history commands, and
lock and report formats.

Set `DOMAIN_NAME` to your case identifier and select its database provider,
connection and variables in JSON. Set `PATH_DATA` and `PATH_LOG` to the
case's output roots.
