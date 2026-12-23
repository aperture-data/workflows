#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname -- "$0")"

export VERSION=${VERSION:-coco-test}
# Build only. This test manages its own standalone database and network.
CLEANUP_ON_EXIT=0 bash ../build.sh

workdir=$(mktemp -d "${TMPDIR:-/tmp}/dataset-ingestion-coco-XXXXXXXX")
network=
cleanup() {
    local status=$? failed=0 cidfile
    for cidfile in "$workdir/ingest.cid" "$workdir/db.cid"; do
        if [[ -s "$cidfile" ]]; then
            docker rm -f "$(<"$cidfile")" >/dev/null || failed=1
        fi
        rm -f -- "$cidfile" || failed=1
    done
    if [[ -n "$network" ]]; then
        docker network rm "$network" >/dev/null || failed=1
    fi
    rmdir -- "$workdir" || failed=1
    if (( status != 0 )); then
        exit "$status"
    fi
    exit "$failed"
}
trap cleanup EXIT

if ! network=$(docker network create "${workdir##*/}"); then
    network=
    exit 1
fi
docker run -d --cidfile "$workdir/db.cid" \
    --network "$network" --network-alias occipital \
    -e OPT_MASTER_KEY=admin \
    -e OPT_KVGD_DB_SIZE=204800 \
    aperturedata/aperturedb:dev

sleep 10

docker run --cidfile "$workdir/ingest.cid" \
    --network "$network" \
    -e WF_LOGS_AWS_CREDENTIALS \
    -e WF_DATA_SOURCE_GCP_BUCKET=ad-demos-datasets \
    -e DB_HOST=occipital \
    -e DB_PORT=55555 \
    -e USE_SSL=false \
    -e BATCH_SIZE=100 \
    -e NUM_WORKERS=8 \
    -e SAMPLE_COUNT=-1 \
    -e DATASET=coco \
    "aperturedata/workflows-dataset-ingestion:$VERSION"
