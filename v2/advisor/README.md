# Decision-only advisors

Neon uses `hapi_agy`; explicit Owner escalation uses `opus_claude` with a new
Context Package and handoff. Both native descriptors reuse the controller D2
run protocol, ledger, quote routing and confirmed close. The shared transport
interface remains injectable for offline tests.

Reserve `advisor-start`, `advisor-reply`, `advisor-close` or `advisor-escalate`
through `v2.cli`. Native starts require resolver-supplied `--spawn-json` matching
the selected agent. `--priority` and `COCODB_ADVISOR_PRIORITY` accept `hapi_agy`;
unsupported backend preferences fail explicitly without rebinding a generation.

Run contract and selection regressions with:

```sh
python3 -B -m unittest discover -s v2/advisor/tests
python3 -B -m unittest v2.tests.test_advisor_routing
```
