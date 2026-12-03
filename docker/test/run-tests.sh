#!/usr/bin/env bash
# A foreground, disposable test run. Only its uniquely labelled resources are removed.
set -euo pipefail

case "${1:---smoke}" in
    --smoke) ;;
    -h|--help)
        echo 'Usage: [V2_SRC=/path/to/core-worktree] docker/test/run-tests.sh [--smoke]'
        exit 0
        ;;
    *) echo 'Expected --smoke (or --help)' >&2; exit 2 ;;
esac
if (( $# > 1 )); then
    echo 'Only --smoke is supported' >&2
    exit 2
fi

test_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
repo_root="$(cd -- "$test_dir/../.." && pwd -P)"
source_root="$(cd -- "${V2_SRC:-$repo_root}" && pwd -P)"
core_source="$source_root/v2"
mounts=(--mount "type=bind,source=$repo_root/v2/advisor,target=/input/advisor,readonly")
mode=core
for path in __init__.py store.py kinds.json reclaim.py hapi_client.py github_sync.py controller.py cli.py; do
    if [[ ! -f "$core_source/$path" ]]; then
        mode=fixture
    fi
done
if ! compgen -G "$core_source/tests/test_*.py" >/dev/null; then
    mode=fixture
fi
if [[ "$mode" == core ]]; then
    mounts+=(--mount "type=bind,source=$core_source,target=/input/core,readonly")
    if [[ -d "$source_root/bridge" ]]; then
        mounts+=(--mount "type=bind,source=$source_root/bridge,target=/input/bridge,readonly")
    elif [[ -d "$repo_root/bridge" ]]; then
        mounts+=(--mount "type=bind,source=$repo_root/bridge,target=/input/bridge,readonly")
    fi
    echo "2B source: $source_root (core mode)"
else
    echo "2B integration PENDING — $source_root has no complete core/test tree; using local fixture"
fi

run_id="$(python3 -c 'from uuid import uuid4; print(uuid4().hex)')"
image="cocodb-v2-test:$run_id"
container="cocodb-v2-test-$run_id"
label="cocodb_run=$run_id"

cleanup() {
    local rc=$?
    trap - EXIT
    set +e

    # --rm normally handles this. The named/labelled check also covers a
    # failed or interrupted docker run, without touching unrelated resources.
    if [[ "$(docker container inspect --format '{{index .Config.Labels "cocodb_run"}}' "$container" 2>/dev/null)" == "$run_id" ]]; then
        docker container rm -f "$container" || rc=1
    fi
    if [[ "$(docker image inspect --format '{{index .Config.Labels "cocodb_run"}}' "$image" 2>/dev/null)" == "$run_id" ]]; then
        docker image rm "$image" || rc=1
    fi

    # A failed build/export can leave an untagged image. The random run label
    # (not a global image/prune operation) is the only reclaim authority.
    local image_ids image_id
    image_ids="$(docker images -a --filter "label=$label" --format '{{.ID}}' | sort -u)" || rc=1
    while IFS= read -r image_id; do
        [[ -n "$image_id" ]] || continue
        if [[ "$(docker image inspect --format '{{index .Config.Labels "cocodb_run"}}' "$image_id" 2>/dev/null)" == "$run_id" ]]; then
            docker image rm "$image_id" || rc=1
        fi
    done <<< "$image_ids"

    local remaining_containers remaining_images
    remaining_containers="$(docker ps -a --filter "label=$label" --format '{{.ID}} {{.Names}}')" || rc=1
    remaining_images="$(docker images -a --filter "label=$label" --format '{{.ID}} {{.Repository}}:{{.Tag}}')" || rc=1
    printf 'docker ps -a --filter label=%s\n%s\n' "$label" "${remaining_containers:-(empty)}"
    printf 'docker images --filter label=%s\n%s\n' "$label" "${remaining_images:-(empty)}"
    if [[ -n "$remaining_containers" || -n "$remaining_images" ]]; then
        echo "Run-owned Docker resources remain: $run_id" >&2
        rc=1
    fi
    exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

echo "Run label: $label"
docker build --pull=false --network=none --label "$label" --tag "$image" \
    --file "$test_dir/Dockerfile.test" "$test_dir"
docker image inspect --format 'Image: {{.Id}} cocodb_run={{index .Config.Labels "cocodb_run"}}' "$image"

run_command=(docker run --rm --init --name "$container" --label "$label" --network none
    --read-only --tmpfs /tmp:rw,exec --env "COCODB_RUN=$run_id" "${mounts[@]}" "$image" "$mode")
printf 'Run command:'
printf ' %q' "${run_command[@]}"
printf '\n'
"${run_command[@]}"
