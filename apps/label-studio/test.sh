#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$(readlink -f "$0")")"
source ../../.commonrc

if [[ $CI_RUN == 0 ]]; then
    build_base
fi

$COMMAND build label-studio
# Start Django and exercise the installed ApertureDB storage provider.
$COMMAND run --rm --no-deps --entrypoint django-admin \
    -e SENTRY_DSN= -e COLLECT_ANALYTICS=false -v "$PWD/tests:/tmp/workflow-tests:ro" \
    label-studio test /tmp/workflow-tests
