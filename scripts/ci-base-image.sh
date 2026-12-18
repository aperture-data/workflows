#!/usr/bin/env bash
# CI hands the base image to its jobs through Docker Hub as <repo>:ci-<hash>,
# where <hash> is the base's input hash from scripts/check-published-inputs.sh.
# A run whose base inputs match an earlier run's reuses that image. The jobs
# pull it by digest, so a later push of the same tag cannot change their base.
#
#   ci-base-image.sh find <repo> <hash> [<revision>]
#       Print <repo>@<digest> of <repo>:ci-<hash> if its input-hash label is
#       <hash> and, when given, its revision label is <revision>.
#       Print nothing if there is no such image.
#   ci-base-image.sh push <image> <repo> <hash>
#       Push the local <image>, whose input-hash label must be <hash>, as
#       <repo>:ci-<hash> and print <repo>@<digest>.
#   ci-base-image.sh pull <repo>@<digest> <image>
#       Pull the base and tag it locally as <image>.
#   ci-base-image.sh sweep <repo> <days>
#       Delete the ci-<hash> tags of <repo> not pushed or pulled for <days>
#       days. Needs DOCKERHUB_USERNAME and DOCKERHUB_PASSWORD for a Docker
#       Hub user that can delete tags; the organization access token CI
#       uses cannot reach the Hub API. DRY_RUN=1 only lists them.
#
# Needs docker, oras, jq and curl, and a docker login with access to <repo>.
set -euo pipefail

label() { jq -r --arg name "$1" '.config.Labels[$name] // ""'; }

case ${1:-} in
find)
    repo=$2 hash=$3 revision=${4:-}
    reference=registry-1.docker.io/$repo:ci-$hash
    if ! digest=$(oras resolve "$reference" 2>&1); then
        [[ $digest == *"$reference: not found"* ]] && exit 0
        printf '%s\n' "$digest" >&2
        exit 1
    fi
    config=$(oras manifest fetch-config --platform linux/amd64 "registry-1.docker.io/$repo@$digest")
    if [[ $(label com.aperturedata.input-hash <<< "$config") != "$hash" ]]; then
        echo "$reference lacks input hash $hash: building" >&2
    elif [[ -n $revision && $(label org.opencontainers.image.revision <<< "$config") != "$revision" ]]; then
        echo "$reference was built from another revision than $revision: building" >&2
    else
        echo "Reusing $reference ($digest)" >&2
        echo "$repo@$digest"
    fi
    ;;
push)
    image=$2 repo=$3 hash=$4
    actual=$(docker image inspect --format '{{ index .Config.Labels "com.aperturedata.input-hash" }}' "$image")
    if [[ $actual != "$hash" ]]; then
        echo "$image has input hash '$actual', expected '$hash'" >&2
        exit 1
    fi
    docker tag "$image" "$repo:ci-$hash"
    output=$(docker push "$repo:ci-$hash")
    printf '%s\n' "$output" >&2
    digest=$(sed -nE 's/.*digest: (sha256:[0-9a-f]{64}).*/\1/p' <<< "$output" | tail -n 1)
    if [[ -z $digest ]]; then
        echo "docker push printed no digest for $repo:ci-$hash" >&2
        exit 1
    fi
    echo "$repo@$digest"
    ;;
pull)
    reference=$2 image=$3
    if [[ ! $reference =~ ^[a-z0-9./_-]+@sha256:[0-9a-f]{64}$ ]]; then
        echo "Expected <repo>@<digest>, got '$reference'" >&2
        exit 1
    fi
    docker pull "$reference"
    docker tag "$reference" "$image"
    ;;
sweep)
    repo=$2 days=$3
    namespace=${repo%%/*} name=${repo#*/}
    api=https://hub.docker.com/v2/namespaces/$namespace/repositories/$name/tags
    token=$(jq -n --arg user "${DOCKERHUB_USERNAME:?}" --arg secret "${DOCKERHUB_PASSWORD:?}" \
            '{identifier: $user, secret: $secret}' \
        | curl -fsS -H 'Content-Type: application/json' -d @- https://hub.docker.com/v2/auth/token \
        | jq -r .access_token)
    cutoff=$(date -u -d "-$days days" +%Y-%m-%dT%H:%M:%SZ)
    # List first: deleting while paging would shift the pages.
    stale=() url="$api?page_size=100"
    while [[ -n $url ]]; do
        page=$(curl -fsS -H "Authorization: Bearer $token" "$url")
        mapfile -t -O "${#stale[@]}" stale < <(jq -r --arg cutoff "$cutoff" '.results[]
            | select(.name | test("^ci-[0-9a-f]{64}$"))
            | select([.tag_last_pushed, .tag_last_pulled] | map(select(. != null)) | max // "" | . < $cutoff)
            | .name' <<< "$page")
        url=$(jq -r '.next // ""' <<< "$page")
    done
    echo "${#stale[@]} tags of $repo unused since $cutoff" >&2
    for tag in "${stale[@]}"; do
        echo "Deleting $repo:$tag" >&2
        [[ -n ${DRY_RUN:-} ]] || curl -fsS -o /dev/null -X DELETE -H "Authorization: Bearer $token" "$api/$tag"
    done
    ;;
*)
    sed -n '2,/^$/s/^# \{0,1\}//p' "$0" >&2
    exit 2
    ;;
esac
