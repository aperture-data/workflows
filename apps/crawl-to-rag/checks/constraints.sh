#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$(readlink -f "$0")")"
project="crawl-rag-constraints-$$"
certdir=$(mktemp -d)
# Use the same local or CI image tag as the workflow build.
run_compose() {
    ../../../compose.sh -p "$project" -f "$PWD/compose.yml" "$@"
}
cleanup() {
    run_compose down -v
    rm -rf "$certdir"
}
trap cleanup EXIT
# Native clients verify the generated stack certificate.
run_compose up -d http-proxy
run_compose cp http-proxy:/etc/aperturedb/certificate/tls.crt "$certdir/ca.crt"
run_compose run --rm \
    -v "$certdir/ca.crt:/ca.crt:ro" -e CA_CERT=/ca.crt tests
