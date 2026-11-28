#!/bin/bash
# Existing cloud templates explicitly select the fork's community settings.
if [[ ${DJANGO_SETTINGS_MODULE:-} == core.settings.label_studio ]]; then
    export DJANGO_SETTINGS_MODULE=adb_label_studio.settings
fi
exec python /app/launch.py
