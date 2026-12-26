#!/usr/bin/env bash
set -eu

source "${RUNFILES_DIR:-$0.runfiles}/rules_shell+/shell/runfiles/runfiles.bash"
manifest="$(rlocation _main/config/crds.yaml)"

if [[ ! -s "$manifest" ]]; then
    echo "No CRDs to install; skipping."
    exit 0
fi

exec kubectl apply -f "$manifest"