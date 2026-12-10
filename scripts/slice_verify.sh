#!/usr/bin/env bash
set -euo pipefail
[[ $# -le 1 ]] || { echo 'Usage: scripts/slice_verify.sh [base_ref]' >&2; exit 2; }
cd "$(git rev-parse --show-toplevel)"
base=${1:-HEAD~1}
git rev-parse --verify --end-of-options "$base^{commit}" >/dev/null
export PYTHONDONTWRITEBYTECODE=1
python3 -m unittest discover -s v2/tests -t .
python3 -m unittest discover -s v2/advisor/tests -t .
smoke_rc=0
V2_SRC=$PWD bash docker/test/run-tests.sh --smoke || smoke_rc=$?
containers=$(docker ps -aq --filter label=cocodb_run)
images=$(docker images -aq --filter label=cocodb_run)
container_count=$(printf '%s\n' "$containers" | awk 'NF {n++} END {print n+0}')
image_count=$(printf '%s\n' "$images" | sort -u | awk 'NF {n++} END {print n+0}')
printf '{"cocodb_run_containers":%s,"cocodb_run_images":%s}\n' "$container_count" "$image_count"
[[ "$container_count/$image_count" == 0/0 ]] || { echo 'cocodb_run resources remain' >&2; exit 1; }
(( smoke_rc == 0 )) || exit "$smoke_rc"
git diff --check "$base"
hints=/home/cclt/ObsNotes/cc_notes/AGENTS/scripts/diff_bloat_hints.py
if [[ -f "$hints" ]]; then
    python3 "$hints" --repo "$PWD" --allow-path v2 --allow-path deploy/release-v2.sh \
        --allow-path scripts/slice_verify.sh "$base" HEAD
fi
# Caller supplies an owner-task absolute path when a review packet is needed.
if [[ -n "${COCODB_REVIEW_PATCH:-}" ]]; then
    [[ "$COCODB_REVIEW_PATCH" == /* ]] || { echo 'COCODB_REVIEW_PATCH must be absolute' >&2; exit 2; }
    git diff --binary "$base" HEAD > "$COCODB_REVIEW_PATCH"
    printf 'review.patch=%s\n' "$COCODB_REVIEW_PATCH"
fi
