# Repository guidance

## General

- Write source code, code comments, CLI text, README content, and documentation
  in English.
- Keep changes scoped to the requested component and preserve existing public
  APIs and configuration formats unless the task requires an explicit change.
- Follow the package layout under `shybox/`; keep workflow entry points and
  runnable examples under `workflow/`.
- In new SHYBOX applications, use the shared managers for logging, command-line
  arguments, and configuration. Import them from the reference modules below
  and use their existing methods for application setup.

  ```python
  from shybox.logging_toolkit.logging_handler import LoggingManager
  from shybox.config_toolkit.arguments_handler import ArgumentsManager
  from shybox.config_toolkit.config_handler import ConfigManager
  ```

  Keep logging setup, argument parsing, and configuration loading in these
  managers. Extend the shared implementation when an application needs behavior
  they do not yet provide.
- Add or update focused tests under `tests/` for behavior changes. Run them with
  the repository environment, for example:

  ```bash
  conda/envs/shybox_base_libraries/bin/python -B -m unittest tests.monitoring.test_resources
  ```

- Do not commit generated monitoring records, plots, local run outputs, or
  temporary workspace files.

## Application headers and logging

- Follow `workflow/monitoring/app_monitoring_lifecycle_example.py` for the
  application header, section separators and English `#` comments. Include
  the application purpose, `__date__` (YYYYMMDD), `__version__`, `__author__`,
  `__library__` and a runnable command using the application's settings file.
- Customize the algorithm information block for each application. Define
  `project_name`, `alg_name`, `alg_type`, `alg_version` and `alg_release`
  (YYYY-MM-DD). Keep the version and date consistent with the header.
- Respect the configured `log` section. When absent or incomplete, use
  `ConfigManager.fill_section_by_default` with `fill_method='method-by_tmp'`,
  an application-specific log filename and a stream handler by default.
- Use `logging_handle.info_header()` for the start and end banners, with
  `LoggingManager.rule_line("=", 78)` for separators. Include the algorithm
  name, version and release date, mark the start and end, and report elapsed
  seconds at completion. Use the regular logger methods for progress and errors.

## Required header metadata for libraries and applications

- Every library, method, utility and application must include the authors,
  modification date, current version and a `# Version history` section inside
  the opening module docstring. The newest entry must match the header version
  and date. Include an entry for the initial version too.
- Start every script's first SHYBOX release at `1.0.0`. Use the actual release
  date and choose the initial history entry according to the script's origin.
  - For a new application or library, use "First release of the <name>
    application in SHYBOX." or "First release of the <name> library in SHYBOX."
  - For a script adapted from another library, use "Refactored for the SHYBOX
    package from <source library>." Preserve original authorship and source
    attribution. Track the upstream version separately from the SHYBOX version.

- Start library, method and utility modules with a module docstring following
  this example. Use the actual filename without the extension, the relevant
  authors, the modification date and the script's own version.

  ```python
  """
  Library Features:

  Name:          lib_utils_code
  Author(s):     Fabio Delogu (fabio.delogu@cimafoundation.org)
  Date:          '20261015'
  Version:       '1.2.0'

  # Version history
  # 1.2.0 (2026-10-15) Added validation for missing input files.
  """
  ```

- Use major.minor.patch script versions (for example, `1.2.0`) for libraries, methods,
  utilities and applications. Assign at most one version per script per day.
  On the first change of a new day, update the version and header date (YYYYMMDD).
  For applications, keep `__version__` and `__date__` synchronized with
  `alg_version` and `alg_release` (YYYY-MM-DD).
- In the header, keep one short English `#` history entry
  per modification date. Summarize the main topic of the day's work. For later
  edits that day, revise the same entry and retain its version. Keep the newest
  entry first and preserve entries from earlier dates.
- Track script versions independently of the SHYBOX package release.

## Commit and release requests

- Whenever the user asks for a commit, include the related metadata and
  documentation updates in the commit. Review `pyproject.toml`, `CHANGELOG`,
  `README.md`, `CITATION.cff`, `docs/releases.rst` and the affected feature,
  installation, application and workflow pages under `docs/`. Update the
  relevant examples, commands, dependencies and configuration references.
- Verify the version against the requested release or the latest published
  SHYBOX tag. Keep the package version, README badge and release summary,
  citation, changelog and Read the Docs release information consistent.
  For ordinary commits, record new work under Unreleased and retain the
  current published version. Do not invent a release or change its date.
- For a new release, update the version and build date in `pyproject.toml`
  and the version and release date in `CITATION.cff`. Date the changelog
  entry with the first update date for that version (`YYYY-MM-DD`).
- Before committing, run focused tests, build changed documentation with
  Sphinx warnings treated as errors, and review the staged diff. For packaging
  changes, build a wheel and verify the installed version outside the checkout.
  Commit the requested changes and their documentation together. Report the
  commit hash, verification results and any checks that could not be completed.

## Monitoring

- Keep execution lifecycle records (`RunMonitor`) separate from resource
  snapshots (`ProcessMemoryMonitor`). They have separate schemas and consumers.
- Use an exact PID when the monitored application is known in-process. Process
  names and command-line substring selectors can match unrelated processes.
- Resource samples include process and host measurements. Process CPU readings
  use `psutil`'s interval-based percentage and may start at zero; retain the
  sampling interval and report units clearly.
- Preserve compatibility with `read_memory_snapshot` and Hydrapp when changing
  the resource snapshot schema. Update the corresponding reader, tests, and
  documentation together if the schema must change.
- Keep per-run identity (application name and execution ID) available when
  linking a lifecycle JSON record to resource CSV output.
