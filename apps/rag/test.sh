#!/bin/bash
set -x
set -euo pipefail

WORKFLOW="rag"
RUNNER_NAME="${RUNNER_NAME:-runner}"
# remove spaces from RUNNER_NAME
RUNNER_NAME="${RUNNER_NAME// /}"
# convert to lowercase (a restriction of docker compose)
RUNNER_NAME="${RUNNER_NAME,,}"

# Get the directory this script is in
export BIN_DIR=$(dirname "$(readlink -f "$0")")
export ROOT_DIR=$BIN_DIR/../..
export TEST_DIR=$BIN_DIR/test

echo "BIN_DIR: $BIN_DIR"
echo "ROOT_DIR: $ROOT_DIR"

cd $BIN_DIR

COMPOSE_MAIN="$ROOT_DIR/docker-compose.yml"
COMPOSE_PROJECT_NAME="${WORKFLOW}-tests"
SANDBOXED_COMPOSE_PROJECT_NAME="${RUNNER_NAME}-${COMPOSE_PROJECT_NAME}"
COMPOSE_SCRIPT="$ROOT_DIR/compose.sh"

export DB_HOST DB_PASS
DB_HOST="${DB_HOST:-http-proxy}"
DB_PASS="${DB_PASS:-admin}"
export DB_PORT=55555

COMMAND="$COMPOSE_SCRIPT -v -p $SANDBOXED_COMPOSE_PROJECT_NAME \
  -f $COMPOSE_MAIN"

# ---- cleanup on exit ----
TEST_LOG=$BIN_DIR/test.log
cleanup() {
  $COMMAND logs >> "$TEST_LOG" 2>&1 || true
  $COMMAND down -v --remove-orphans || true
}
trap cleanup EXIT

# ---- run tests ----
echo ">>> Running $WORKFLOW tests (project=$COMPOSE_PROJECT_NAME)"



if [ ${CI_RUN:-0} -eq 0 ]; then
  (cd "$ROOT_DIR/base/docker" && bash build.sh)
fi

$COMMAND build crawl-website text-extraction text-embeddings "$WORKFLOW"

echo "Writing logs to $TEST_LOG"
$COMMAND run --rm --no-deps -w /app -v "$BIN_DIR/tests:/tests:ro" "$WORKFLOW" \
  python -B -m unittest discover -s /tests -p test_retrieve.py -v 2>&1 | tee "$TEST_LOG"

$COMMAND up -d "$WORKFLOW"
# Startup includes loading the models. Retry connection failures and HTTP 503.
$COMMAND exec -T "$WORKFLOW" bash -euo pipefail <<'CHECK'
curl --fail --silent --show-error --retry 30 --retry-delay 5 --retry-connrefused \
  --max-time 60 --retry-max-time 180 -H "Authorization: Bearer $WF_TOKEN" \
  "http://localhost:8000/rag/retrieve?query=ApertureDB" |
  jq -e '.query == "ApertureDB" and .count > 0 and .count == (.documents | length)
    and (.documents[0].content | length > 0) and (has("answer") | not)'
CHECK
