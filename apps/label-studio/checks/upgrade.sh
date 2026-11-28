#!/usr/bin/env bash
# LABEL_STUDIO_IMAGE=<built workflow image> bash checks/upgrade.sh
set -euo pipefail
cd "$(dirname "$0")"
compose=(docker compose -f compose.yml --project-name "ls-upgrade-$$-$RANDOM")
trap '"${compose[@]}" down -v' EXIT
"${compose[@]}" up -d database
"${compose[@]}" run --rm --user 0 candidate 'mkdir /fixture/legacy && chown -R 1001:0 /fixture'
"${compose[@]}" run --rm candidate 'python /checks/seed_database.py'
"${compose[@]}" run --rm legacy '/usr/bin/python3 /label-studio/label_studio/manage.py migrate --noinput && /usr/bin/python3 /checks/create_legacy_project.py'
"${compose[@]}" run --rm candidate 'cp -a /fixture/legacy /fixture/copy && python -m django migrate --noinput && python /checks/verify_upgrade.py'
