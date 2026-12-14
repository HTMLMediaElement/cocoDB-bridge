#!/usr/bin/env bash
# Publish one pinned checkout; runtime credentials remain owned by systemd.
set -euo pipefail
dry_run=0
skip_tests=0
ref=
for arg in "$@"; do
    case "$arg" in
        --dry-run) dry_run=1 ;;
        --skip-tests) skip_tests=1 ;;
        -h|--help) echo 'Usage: deploy/release-v2.sh [--dry-run] [--skip-tests] <commit_or_ref>'; exit 0 ;;
        -*) echo "Unknown option: $arg" >&2; exit 2 ;;
        *) [[ -z "$ref" ]] || { echo 'Expected one commit or ref' >&2; exit 2; }; ref=$arg ;;
    esac
done
[[ -n "$ref" ]] || { echo 'Expected a commit or ref' >&2; exit 2; }
repo=$(git rev-parse --show-toplevel)
cd "$repo"
# Runtime mapping links are untracked in the registered development checkout.
# They are not released. All source changes must be committed.
[[ -z "$(git status --porcelain --untracked-files=no)" ]] || {
    echo 'Tracked worktree/index changes must be committed before release' >&2; exit 1;
}
while IFS= read -r -d '' path; do
    case "$path" in
        .agents/*|.dsh/*|.claude|CLAUDE.md|tasks) ;;
        *) echo "Untracked source must be committed before release: $path" >&2; exit 1 ;;
    esac
done < <(git ls-files --others --exclude-standard -z)
sha=$(git rev-parse --verify --end-of-options "$ref^{commit}")
git cat-file -e "$sha:v2/cli.py"
prod_root=${COCODB_V2_PROD_ROOT:-/home/cclt/soft/cocodb-prod}
target="$prod_root/$sha"
dropin_root=${COCODB_V2_SYSTEMD_DIR:-${XDG_CONFIG_HOME:-$HOME/.config}/systemd/user}
dropin="$dropin_root/cocodb-v2.service.d/20-production-checkout.conf"
if [[ -e "$target" ]]; then
    [[ "$(git -C "$target" rev-parse --show-toplevel)" == "$target" &&
       "$(git -C "$target" rev-parse HEAD)" == "$sha" &&
       -z "$(git -C "$target" symbolic-ref -q HEAD || true)" &&
       -z "$(git -C "$target" status --porcelain)" ]] || {
        echo 'Existing production checkout is not the clean detached target' >&2; exit 1;
    }
fi
if (( dry_run )); then
    printf 'commit=%s\ncheckout=%s\ntests=%s\ndropin=%s\nrestart=cocodb-v2.service\n' \
        "$sha" "$target" "$((1 - skip_tests))" "$dropin"
    exit 0
fi
if [[ ! -e "$target" ]]; then
    mkdir -p "$prod_root"
    git worktree add --detach "$target" "$sha"
fi
if (( ! skip_tests )); then
    (cd "$target" && PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s v2/tests -t .)
fi
# No writes to a published checkout after creation/testing.
[[ -z "$(git -C "$target" status --porcelain)" ]] || {
    echo 'Production checkout changed during validation' >&2; exit 1;
}
mkdir -p "$(dirname "$dropin")"
printf '[Service]\nWorkingDirectory=%s\n' "$target" > "$dropin"
export XDG_RUNTIME_DIR=${XDG_RUNTIME_DIR:-/run/user/$(id -u)}
export DBUS_SESSION_BUS_ADDRESS=${DBUS_SESSION_BUS_ADDRESS:-unix:path=$XDG_RUNTIME_DIR/bus}
systemctl --user daemon-reload
systemctl --user restart cocodb-v2.service
for attempt in {1..10}; do
    state=$(systemctl --user show cocodb-v2.service -p ActiveState --value)
    pid=$(systemctl --user show cocodb-v2.service -p MainPID --value)
    restarts=$(systemctl --user show cocodb-v2.service -p NRestarts --value)
    cwd=$(readlink "/proc/$pid/cwd" || true)
    if [[ "$state" == active && "$pid" =~ ^[1-9][0-9]*$ && "$cwd" == "$target" && "$restarts" == 0 ]]; then
        # A second readback catches immediate startup failure/restart.
        sleep 1
        if [[ "$(systemctl --user show cocodb-v2.service -p ActiveState --value)" == active &&
              "$(systemctl --user show cocodb-v2.service -p MainPID --value)" == "$pid" &&
              "$(systemctl --user show cocodb-v2.service -p NRestarts --value)" == 0 ]]; then
            link="$prod_root/.current.$$"
            ln -s "$target" "$link"
            trap 'rm -f "$link"' EXIT
            mv -Tf "$link" "$prod_root/current"
            printf 'commit=%s\nActiveState=%s\nMainPID=%s\ncwd=%s\nNRestarts=%s\n' "$sha" "$state" "$pid" "$cwd" "$restarts"
            exit 0
        fi
    fi
    sleep 1
done
printf 'Release readback failed: ActiveState=%s MainPID=%s cwd=%s NRestarts=%s\n' "$state" "$pid" "$cwd" "$restarts" >&2
exit 1
