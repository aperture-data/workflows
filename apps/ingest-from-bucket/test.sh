#!/bin/bash
set -euo pipefail
cd "$(dirname "$(readlink -f "$0")")"
source ../../.commonrc

cleanup_bucket_test() {
  local ret=$?
  $COMMAND logs >> "$TEST_LOG" 2>&1 || true
  $COMMAND down -v --remove-orphans
  final_banner "$ret"
  exit "$ret"
}
trap cleanup_bucket_test EXIT

if [ "$CI_RUN" -eq 0 ]; then
  build_base
fi
$COMMAND build ingest-from-bucket
$COMMAND up --no-build --exit-code-from tests tests 2>&1 | tee "$TEST_LOG"
