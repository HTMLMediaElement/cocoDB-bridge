# Decision-only advisors

Neon uses `hapi_agy`; explicit Owner escalation uses `opus_cursor` (HAPI agent `cursor`) with a new
Context Package and handoff. Both native descriptors reuse the controller D2
run protocol, ledger, quote routing and confirmed close. The shared transport
interface remains injectable for offline tests. Historical `opus_claude` bindings
remain readable and pinned to Claude.

Each `[adv]`/`[rev]` generation allows 1–3 conversation turns: initial dispatch
plus at most two replies. The SQLite run ledger enforces the cap; replaying an
existing run id adds no turn. Tool calls within a turn are unlimited. Close or
start a new generation after the cap.

Reserve `advisor-start`, `advisor-reply`, `advisor-close` or `advisor-escalate`
through `v2.cli`. Native starts require resolver-supplied `--spawn-json` matching
the selected agent. `--priority` and `COCODB_ADVISOR_PRIORITY` accept `hapi_agy`;
unsupported backend preferences fail explicitly without rebinding a generation.

Run contract and selection regressions with:

```sh
python3 -B -m unittest discover -s v2/advisor/tests
python3 -B -m unittest v2.tests.test_advisor_routing
```
