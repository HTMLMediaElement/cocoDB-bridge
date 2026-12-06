#!/usr/bin/env bash
# Local D7 rehearsal only: fake HAPI/GitHub, temporary Git worktrees/ledger,
# network-none disposable Docker.
# This never deploys, sends a live Issue, or claims the real D7 business gate.
set -euo pipefail
case "${1:-}" in
    "") ;;
    -h|--help)
        echo 'Usage: deploy/route-a-d7-canary.sh (offline rehearsal only)'
        exit 0 ;;
    *) echo 'Unknown argument' >&2; exit 2 ;;
esac
if (( $# > 1 )); then
    echo 'At most one option is accepted' >&2
    exit 2
fi

root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)"
cd "$root"
export PYTHONDONTWRITEBYTECODE=1
echo 'D7 offline rehearsal: admission, Owner/Quote routing, known stop, exact reclamation'
env -u COCODB_HAPI_TOKEN -u COCODB_HAPI_URL -u COCODB_V2_DB \
    python3 -m unittest v2.tests.test_controller v2.tests.test_advisor_routing v2.tests.test_reclaim -v
python3 docker/test/test_cleanup.py -v
V2_SRC="$root" bash docker/test/run-tests.sh --smoke
echo 'D7 offline rehearsal: PASS; actual auxiliary Canary and consecutive real business Issues: NOT_RUN'
