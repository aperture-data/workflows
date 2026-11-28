#!/usr/bin/env bash
set -euo pipefail

args=(init -q)
if [[ -n ${LABEL_STUDIO_CREATE_PROJ_TITLE:-} ]]; then
    args+=("$LABEL_STUDIO_CREATE_PROJ_TITLE")
fi
label-studio "${args[@]}"

setup=(adb_workflow_setup)
if [[ -n ${LABEL_STUDIO_STORAGE_TITLE:-} ]]; then
    setup+=(--project-title "$LABEL_STUDIO_CREATE_PROJ_TITLE" --storage-title "$LABEL_STUDIO_STORAGE_TITLE")
fi
django-admin "${setup[@]}"
