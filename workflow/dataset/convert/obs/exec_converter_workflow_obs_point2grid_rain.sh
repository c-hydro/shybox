#!/bin/bash -e

## ---------------------------------------------------------------------------------------------------------------------------------
## ALGORITHM INFO

# Author(s): Fabio Delogu (fabio.delogu@cimafoundation.org)
# Version history
# 1.0.0 (2026-12-30) First release of the rain converter launcher in SHYBOX.
# Run: ./exec_converter_workflow_obs_point2grid_rain.sh realtime 0
set -euo pipefail

# script info
script_name='SHYBOX - RAIN POINT TO GRID CONVERTER'
script_version='1.0.0'
script_date='2026/12/30'
## ---------------------------------------------------------------------------------------------------------------------------------

## ---------------------------------------------------------------------------------------------------------------------------------
## SETTINGS INFO

# declaration(s)
export ROOT_MAIN="${ROOT_MAIN:-/home/idrologia/share/FloodProofs_v4}"
package_folder="$ROOT_MAIN/library/package_shybox"
application_folder="$ROOT_MAIN/library/package_shybox/workflow/dataset/convert/obs"
application_file="$application_folder/app_converter_workflow_obs_point2grid_rain_main.py"

settings_folder="${SHYBOX_OBS_SETTINGS_FOLDER:-/home/idrologia/share/FloodProofs_v4/fp_tools_preprocessing/weather_stations}"
settings_file="$settings_folder/app_converter_workflow_obs_point2grid_rain_realtime.json"

lock_folder="$ROOT_MAIN/locks/converter/ground_network"
env_folder_src="$ROOT_MAIN/envs/downloader/ground_network/%Y/%m/%d"
env_folder_dst="$ROOT_MAIN/envs/converter/ground_network/%Y/%m/%d"
# Match the downloader's existing filename for the optional source.
env_file_template_src='env_{run_name}_{run_variable}_{run_time}.env'
env_file_template_dst='env_{run_name}_{run_variable}_{run_time}.env'
mandatory_flag_src=false
mandatory_flag_dst=false
print_flag_env=true
monitoring_folder="$ROOT_MAIN/monitoring/converter/ground_network"
virtual_env_python="$ROOT_MAIN/library/conda_shybox_base/envs/shybox_base_libraries/bin/python"
run_variable='rain'

# check variables from system or script
settings_file="${SHYBOX_OBS_SETTINGS_FILE:-$settings_file}"
lock_folder="${SHYBOX_LOCK_DIR:-$lock_folder}"
env_folder_src="${SHYBOX_ENV_DIR_SRC:-$env_folder_src}"
env_folder_dst="${SHYBOX_ENV_DIR_DST:-${SHYBOX_REPORT_DIR:-$env_folder_dst}}"
env_file_template_src="${SHYBOX_ENV_FILE_TEMPLATE_SRC:-$env_file_template_src}"
env_file_template_dst="${SHYBOX_ENV_FILE_TEMPLATE_DST:-$env_file_template_dst}"
virtual_env_name="${SHYBOX_CONDA_ENV:-shybox_base_libraries}"
run_variable="${SHYBOX_RUN_VARIABLE:-$run_variable}"

# Require existing readable environment files only when explicitly enabled.
mandatory_flag_src="${SHYBOX_ENV_MANDATORY_SRC:-$mandatory_flag_src}"
mandatory_flag_dst="${SHYBOX_ENV_MANDATORY_DST:-$mandatory_flag_dst}"
print_flag_env="${SHYBOX_ENV_PRINT:-$print_flag_env}"
flag_force="${flag_force:-false}"
for flag in mandatory_flag_src mandatory_flag_dst print_flag_env flag_force; do
    case "${!flag}" in
        true|false) ;;
        *) printf '%s must be true or false.\n' "$flag" >&2; exit 2 ;;
    esac
done

# lock file
lock_file_template="${lock_folder%/}/lock_{run_name}_{run_variable}_{run_time}.lock"

# environmental variable(s)
export DOMAIN_NAME="${DOMAIN_NAME:-vda}"
export PATH_APP="${PATH_APP:-$package_folder}"
export PATH_GEO="${PATH_GEO:-$ROOT_MAIN/data/data_static/obs}"
export PATH_SRC="${PATH_SRC:-$ROOT_MAIN/data/data_dynamic/source/ground_network/weather_stations}"
export PATH_DST="${PATH_DST:-$ROOT_MAIN/data/data_dynamic/destination/ground_network/maps}"
export PATH_TMP="${PATH_TMP:-$ROOT_MAIN/tmp/converter/ground_network}"
export PATH_LOG="${PATH_LOG:-$ROOT_MAIN/logs/converter/ground_network}"
export PATH_MONITORING_REPORT="${PATH_MONITORING_REPORT:-$monitoring_folder}"
export PYTHONPATH="$package_folder${PYTHONPATH:+:$PYTHONPATH}"
# Use the local GRISO implementation when available.
if [[ -d "$package_folder/shybox/external_toolkit/prism/src/prism" ]]; then
    export PYTHONPATH="$PYTHONPATH:$package_folder/shybox/external_toolkit/prism/src"
fi
## ---------------------------------------------------------------------------------------------------------------------------------

## ---------------------------------------------------------------------------------------------------------------------------------
## USAGE INFO
# usage
usage() {
    cat <<'HELP'
Usage:
  exec_converter_workflow_obs_point2grid_rain.sh [--dry-run] [-f|--force] [--settings-file FILE] [realtime [LOOKBACK_HOURS]]
  exec_converter_workflow_obs_point2grid_rain.sh [--dry-run] [-f|--force] [--settings-file FILE] history TIME_START TIME_END

Realtime uses the current Europe/Rome hour and a four-hour lookback by default.
Use realtime 0 for the current hour only. TIME_PERIOD exported to Python includes both bounds.
History takes inclusive hourly bounds in the form 'YYYY-MM-DD HH:00'.
SHYBOX_OBS_SETTINGS_FOLDER defaults to /home/idrologia/share/FloodProofs_v4/fp_tools_preprocessing/weather_stations.
Use --dry-run to preview paths and the command without running Python or creating files.
A readable destination .env skips conversion regardless of its recorded status.
Use -f, --force or flag_force=true to rerun. A forced run under a held lock
writes a separate destination .env file.
SHYBOX_RUN_VARIABLE overrides the variable label used in lock and .env names.
Set SHYBOX_ENV_DIR_SRC/DST and SHYBOX_ENV_FILE_TEMPLATE_SRC/DST independently.
Both folders and filenames accept {run_name}, {run_variable}, {run_time}
and date formats such as %Y/%m/%d or %Y%m%d%H based on TIME_END.
Set SHYBOX_ENV_MANDATORY_SRC or SHYBOX_ENV_MANDATORY_DST to true to require
an existing readable file before conversion. Both default to false.
Set SHYBOX_ENV_PRINT=false to hide PRINT ENV messages and their variable tables (default true).
The destination is still written after execution. Dry runs skip file checks.
PATH_MONITORING_REPORT sets the base directory for Python JSON reports.
HELP
}

usage_error() {
    printf '%s\n' "$1" >&2
    usage >&2
    exit 2
}

dry_run=false
arguments=()
while (($#)); do
    case "$1" in
        --settings-file)
            (($# >= 2)) || usage_error '--settings-file requires a path.'
            settings_file="$2"
            shift
            ;;
        --dry-run) dry_run=true ;;
        -f|--force) flag_force=true ;;
        -h|--help) usage; exit 0 ;;
        -*) usage_error "Unknown option $1." ;;
        *) arguments+=("$1") ;;
    esac
    shift
done
set -- "${arguments[@]}"
[[ "$settings_file" = /* ]] || settings_file="$PWD/$settings_file"
## ---------------------------------------------------------------------------------------------------------------------------------

## ---------------------------------------------------------------------------------------------------------------------------------
## RUN NAME AND TIME

# Convert local clock labels to seconds without applying a time-zone offset.

hour_seconds() {
    [[ "$1" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}\ [0-9]{2}:00$ ]] || return 1
    date -u -d "$1" +%s
}

# run name
run_name="${1:-realtime}"
case "$run_name" in
    realtime)
        (($# <= 2)) || usage_error 'Realtime accepts one optional LOOKBACK_HOURS.'
        time_end="$(TZ=Europe/Rome date '+%Y-%m-%d %H:00')"
        requested_period="${2:-${TIME_PERIOD:-4}}"
        [[ "$requested_period" =~ ^[0-9]{1,8}$ ]] || usage_error 'LOOKBACK_HOURS must be a nonnegative integer.'
        lookback=$((10#$requested_period))
        end_seconds="$(hour_seconds "$time_end")"
        start_seconds=$((end_seconds - lookback * 3600))
        time_start="$(date -u -d "@$start_seconds" '+%Y-%m-%d %H:00')"
        ;;
    history)
        (($# == 3)) || usage_error 'History requires TIME_START and TIME_END.'
        time_start="$2"
        time_end="$3"
        start_seconds="$(hour_seconds "$time_start")" || usage_error 'Use hourly dates in the form YYYY-MM-DD HH:00.'
        end_seconds="$(hour_seconds "$time_end")" || usage_error 'Use hourly dates in the form YYYY-MM-DD HH:00.'
        ((start_seconds <= end_seconds)) || usage_error 'TIME_START must be earlier than or equal to TIME_END.'
        ;;
    *) usage_error "Unknown mode $run_name." ;;
esac

# run time
# The converter counts both hourly bounds, including single-hour runs.
export TIME_START="$time_start" TIME_END="$time_end"
export TIME_RUN="$time_end" TIME_PERIOD="$(((end_seconds - start_seconds) / 3600 + 1))"
run_time="$(date -u -d "@$end_seconds" '+%Y%m%d_%H')"
[[ "$run_variable" =~ ^[a-zA-Z0-9_-]+$ ]] || usage_error 'Use only letters, numbers, underscores or hyphens in the run variable.'

render_run_path() {
    local path="$1"
    path="${path//\{run_name\}/$run_name}"
    path="${path//\{run_variable\}/$run_variable}"
    path="${path//\{run_time\}/$run_time}"
    date -u -d "@$end_seconds" "+$path"
}
## ---------------------------------------------------------------------------------------------------------------------------------

## ---------------------------------------------------------------------------------------------------------------------------------
## COMMAND-LINE

# organize envs file
env_file_src="$(render_run_path "${env_folder_src%/}/$env_file_template_src")"
env_file_dst="$(render_run_path "${env_folder_dst%/}/$env_file_template_dst")"
[[ "$env_file_src" != "$env_file_dst" ]] || usage_error 'Source and destination .env paths must differ.'

# create python command
if [[ -n "${SHYBOX_PYTHON:-}" ]]; then
    python_command=("$SHYBOX_PYTHON")
elif [[ -n "${SHYBOX_CONDA_BIN:-}" ]]; then
    python_command=("$SHYBOX_CONDA_BIN" run --no-capture-output --name "$virtual_env_name" python)
else
    python_command=("$virtual_env_python")
fi
# Compose the Python command.
command_line=("${python_command[@]}" -B "$application_file" -settings_file "$settings_file" -time "$TIME_RUN")
if [[ "$flag_force" == true ]]; then command_line+=(-f); fi
## ---------------------------------------------------------------------------------------------------------------------------------

## ---------------------------------------------------------------------------------------------------------------------------------
## BANNERS INFO

# start banner
print_start_banner() {
    # info script start
    printf ' ===================================================================================\n'
    printf ' ==> %s (Version: %s Release_Date: %s)\n' "$script_name" "$script_version" "$script_date"
    printf ' ==> START ...\n'
}

# end banner
print_end_banner() {
    # info script end
    printf ' ==> %s (Version: %s Release_Date: %s)\n' "$script_name" "$script_version" "$script_date"
    printf ' ==> ... END\n'
    printf ' ==> Bye, Bye\n'
    printf ' ===================================================================================\n'
}
## ---------------------------------------------------------------------------------------------------------------------------------

## ---------------------------------------------------------------------------------------------------------------------------------
## EXECUTION INFO

# print start banner
print_start_banner

# print application message
printf ' ==> APPLICATION INFO\n'

# print info
printf ' ==> MODE: %s\n' "$run_name"
printf ' ==> From %s to %s (TIME_PERIOD=%s)\n' "$time_start" "$TIME_RUN" "$TIME_PERIOD"
printf '\n ==> ENV SRC FILE: %s\n' "$env_file_src"
printf ' ==> ENV DST FILE: %s\n' "$env_file_dst"
printf ' ==> FLAGS: mandatory_flag_src=%s mandatory_flag_dst=%s print_flag_env=%s\n\n' \
    "$mandatory_flag_src" "$mandatory_flag_dst" "$print_flag_env"
printf ' ==> COMMAND LINE:'
printf ' %q' "${command_line[@]}"
printf '\n\n'

if [[ "$dry_run" == true ]]; then
    printf ' ==> Dry run complete. Python was not started.\n'
    exit 0
fi
## ---------------------------------------------------------------------------------------------------------------------------------

## ---------------------------------------------------------------------------------------------------------------------------------
## EXECUTION INITIALIZATION

# method to require env file
require_env_file() {
    if [[ ! -f "$1" || ! -r "$1" ]]; then
        printf 'Missing or unreadable mandatory %s environment file: %s\n' "$2" "$1" >&2
        exit 1
    fi
}

# method to prints env file
print_env_file() {
    local direction="$1" path="$2" line
    if [[ "$print_flag_env" == true && -f "$path" && -r "$path" ]]; then
        printf ' ::: PRINT ENV %s FILE: %s\n\n' "$direction" "$path"
        printf ' %-22s | %s\n' 'Variable' 'Value'
        printf ' %s\n' '-----------------------+--------------------------------------------------------------'
        while IFS= read -r line || [[ -n "$line" ]]; do
            [[ "$line" =~ ^[a-zA-Z_][a-zA-Z0-9_]*= ]] || continue
            printf ' %-22s | %s\n' "${line%%=*}" "${line#*=}"
        done < "$path" || printf 'Cannot display %s\n' "$path" >&2
        printf '\n'
    elif [[ "$direction" == DST ]]; then
        printf '\n'
    fi
}

# method to skip env file if exists
skip_env_file_if_exists() {
    if [[ "$flag_force" == false && -f "$env_file_dst" && -r "$env_file_dst" ]]; then
        if [[ "$1" == initialization ]]; then print_env_file SRC "$env_file_src"; fi
        printf ' ::: SKIP CONVERSION: ENV DST FILE already exists: %s\n\n' "$env_file_dst"
        printf ' ==> APPLICATION SUCCESS\n'
        print_env_file DST "$env_file_dst"
        print_end_banner
        exit 0
    fi
}

# print application message
printf ' ==> APPLICATION INITIALIZATION\n'
# manage env destination file
skip_env_file_if_exists initialization

# check env destination file
if [[ "$mandatory_flag_dst" == true ]]; then
    require_env_file "$env_file_dst" destination
fi

# method to treat assignments as data. Only the source STATUS affects the run record.
read_source_status() {
    local line
    while IFS= read -r line || [[ -n "$line" ]]; do
        case "$line" in
            STATUS=success|STATUS=failed) source_status="${line#STATUS=}"; break ;;
        esac
    done < "$1"
}

# check env source
source_status=unchecked
if [[ "$mandatory_flag_src" == true ]]; then
    require_env_file "$env_file_src" source
    [[ ! "$env_file_src" -ef "$env_file_dst" ]] || usage_error 'Source and destination refer to the same file.'
    source_status=unknown
    printf ' ::: READ ENV SRC FILE: %s\n' "$env_file_src"
    read_source_status "$env_file_src"
fi

# print env table
print_env_file SRC "$env_file_src"

# manage lock file
if [[ "$print_flag_env" != true || ! -f "$env_file_src" || ! -r "$env_file_src" ]]; then printf '\n'; fi
lock_file="$(render_run_path "$lock_file_template")"
mkdir -p -- "$(dirname -- "$lock_file")" "$(dirname -- "$env_file_dst")"
exec 9>>"$lock_file"
flock -n -E 75 9 || {
    result=$?
    if ((result != 75)); then exit "$result"; fi
    if [[ "$flag_force" == false ]]; then
        printf 'Run is locked: %s\n' "$lock_file" >&2
        exit "$result"
    fi
    exec 9>&-
    env_file_dst="${env_file_dst%.env}_forced_$$.env"
    printf 'Forcing run despite held lock %s\n' "$lock_file" >&2
}

# Another run may have finished while this launcher was initializing.
skip_env_file_if_exists locked
started=$SECONDS

# method to write env file
write_env_file() {
    local result=$? status=failed temporary=''
    trap - EXIT
    if ((result == 0)); then status=success; fi
    if temporary="$(mktemp -- "$env_file_dst.XXXXXX")" &&
        printf 'STATUS=%q\nRUN_NAME=%q\nRUN_VARIABLE=%q\nTIME_RUN=%q\nTIME_START=%q\nTIME_END=%q\nTIME_PERIOD=%q\nEXECUTION_TIME=%q\nEXIT_CODE=%q\nENV_FILE_SRC=%q\nSOURCE_STATUS=%q\n' \
            "$status" "$run_name" "$run_variable" "$TIME_RUN" "$time_start" "$time_end" "$TIME_PERIOD" \
            "$((SECONDS - started))" "$result" "$env_file_src" "$source_status" > "$temporary" &&
        mv -f -- "$temporary" "$env_file_dst"; then
        if ((result == 0)); then
            printf '\n ==> APPLICATION SUCCESS\n'
        else
            printf '\n ==> failed.\n'
        fi
        printf ' ::: WRITE ENV DST FILE: %s\n' "$env_file_dst"
        print_env_file DST "$env_file_dst"
    else
        if [[ -n "$temporary" ]]; then rm -f -- "$temporary"; fi
        printf 'Could not write environment file %s\n' "$env_file_dst" >&2
        if ((result == 0)); then result=1; fi
    fi
    return "$result"
}
trap write_env_file EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
## ---------------------------------------------------------------------------------------------------------------------------------

## ---------------------------------------------------------------------------------------------------------------------------------
## APPLICATION RUN

# run Python with the selected settings and time
printf ' ==> APPLICATION RUN\n\n'
"${command_line[@]}"

# write env file
write_env_file

# print end banner
print_end_banner
## ----------------------------------------------------------------------------------------------------------------------------------
