#!/usr/bin/env bash
set -euo pipefail

merge_folder="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd -- "$merge_folder/../../.." && pwd)"

usage() {
    cat <<'HELP'
Usage: run_merging.sh MERGER.py [merger arguments]

Select an HMC or S3M merger by its filename in this directory.
The launcher checks the SHYBOX Conda environment before running the merger.
Set SHYBOX_CONDA_ROOT to use a different Conda prefix and SHYBOX_CONDA_ENV
to select a different environment name.
HELP
}

case "${1:-}" in
    -h|--help) usage; exit 0 ;;
    app_merger_by_*.py)
        if [[ "$1" == */* || ! -f "$merge_folder/$1" ]]; then
            printf 'Unknown merger %s\n' "$1" >&2
            exit 2
        fi
        merger="$merge_folder/$1"
        shift
        ;;
    *) usage >&2; exit 2 ;;
esac

conda_root="$(realpath -m -- "${SHYBOX_CONDA_ROOT:-$repo_root/conda}")"
conda_env="${SHYBOX_CONDA_ENV:-shybox_base_libraries}"
if [[ ! "$conda_env" =~ ^[[:alnum:]_][[:alnum:]_.-]*$ || "$conda_env" == base ]]; then
    printf 'Invalid SHYBOX_CONDA_ENV name %s\n' "$conda_env" >&2
    exit 2
fi

conda_bin="$conda_root/bin/conda"
env_prefix="$conda_root/envs/$conda_env"
python_command=("$conda_bin" run --no-capture-output --prefix "$env_prefix" python -B)

environment_ready() {
    [[ -x "$conda_bin" && -x "$env_prefix/bin/python" ]] &&
        "${python_command[@]}" -c \
            'import numpy, scipy, pandas, xarray, rasterio, rioxarray, netCDF4, pyresample, tabulate; from osgeo import gdal'
}

install_environment() (
    # Serialize setup for launchers using the same Conda prefix.
    mkdir -p -- "$(dirname -- "$conda_root")"
    exec 9>>"${conda_root}.merge-setup.lock"
    flock 9
    if environment_ready; then
        return
    fi

    printf 'Setting up SHYBOX Conda environment at %s\n' "$env_prefix"
    installer_tmp="$(mktemp -d)"
    trap 'rm -rf -- "$installer_tmp"' EXIT
    TMPDIR="$installer_tmp" CONDA_ENVS_PATH="$conda_root/envs" bash "$repo_root/setup_shybox_base.sh" \
        shybox_base "$conda_root" shybox_base_settings "$conda_env" "$repo_root/requirements_shybox_base.yaml"
    if ! environment_ready; then
        printf 'SHYBOX Conda environment is unavailable at %s\n' "$env_prefix" >&2
        return 1
    fi
)

if ! environment_ready; then
    install_environment
fi

export PYTHONPATH="$repo_root${PYTHONPATH:+:$PYTHONPATH}"
exec "${python_command[@]}" "$merger" "$@"
