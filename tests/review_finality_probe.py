"""HOST A/B only: real-reviewer runtime completion probe for §21.4b.

Use the candidate bridge, same-version real HAPI reviewer and managed helper,
with an isolated journal, task, author lease, non-business PR and review dir.
No production journal, existing business review, or new login/credential.
The isolated Owner must consume its result turn without publishing/applying
until the negative digest control has been recorded.
Run from the tested source root, in the isolated Owner/core environments as
appropriate; AB_EVIDENCE is the Host A/B task's own evidence directory.

Host isolated test seam (existing Owner authentication and core/helper access;
uses the real review.prepare and review.prepare helper exactly once, with only
its fixture prompt changed):
  PYTHONPATH=. python3 tests/review_finality_probe.py --journal "$AB_JOURNAL" --stage prepare --repo "$AB_REPO" --pr "$AB_PR" --author-operation-id "$AB_AUTHOR_OP" > "$AB_EVIDENCE/prepare.json"
Owner:
  cocodb-bridge-sa review dispatch --repo "$AB_REPO" --pr "$AB_PR" --contract-revision p9-e1
Set AB_REVIEW_OP from that dispatch receipt. The actual reviewer is asked to
write the approved header, wait inside the SAME tool/turn for the unique
resume file returned by prepare.json, append the body, then naturally end.
This bounded test gate is not an idle/finality threshold or a synthetic HAPI
result. Wait for the header and one normal candidate tick, then Core:
  PYTHONPATH=. python3 tests/review_finality_probe.py --journal "$AB_JOURNAL" --operation-id "$AB_REVIEW_OP" --stage header > "$AB_EVIDENCE/header.json"
Only in the isolated reviewer directory, release that same turn:
  AB_RESUME_FILE=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["resume_file"])' "$AB_EVIDENCE/prepare.json")
  touch "$AB_RESUME_FILE"
After natural completion and a candidate tick, Core:
  PYTHONPATH=. python3 tests/review_finality_probe.py --journal "$AB_JOURNAL" --operation-id "$AB_REVIEW_OP" --stage complete --header-receipt "$AB_EVIDENCE/header.json"
After the actual isolated Owner has consumed the result turn, Core:
  PYTHONPATH=. python3 tests/review_finality_probe.py --journal "$AB_JOURNAL" --operation-id "$AB_REVIEW_OP" --stage invocation

Header must be live/unaccepted; complete must have the same operation,
HAPI session/localId/head/round, new artifact SHA, stable idle with the actual
reply on that dispatch, no legacy native terminal evidence, reviewed/completed
and one original-audience outbox/event containing the reply and artifact.
If the backend has no exact localId/current reply or a legacy native terminal
already proves finality, retain the sanitized receipts and report NOT_PROVEN
for this A/B. Do not synthesize results. Host A/B separately verifies the
outbox's real invocation and business turn, not just the queue ACK.

Negative apply control, ONLY in that isolated review (AB_REVIEW_FILE is the
review_file in prepare.json):
  printf '\nB probe tamper\n' >> "$AB_REVIEW_FILE"
  PYTHONPATH=. python3 tests/review_finality_probe.py --journal "$AB_JOURNAL" --operation-id "$AB_REVIEW_OP" --stage tamper
  cocodb-bridge-sa review apply --repo "$AB_REPO" --pr "$AB_PR"
Expect review_artifact_mismatch before any publication. Evidence stages are
read-only; prepare creates only a fresh isolated helper-owned fixture.
"""

import argparse
from contextlib import closing
import json
from pathlib import Path
import uuid

from bridge import bridge_daemon, hapi, journal, owner, owner_broker, review


def frame_receipts(messages):
    """Frame shape, never raw provider output or artifact content."""
    frames = []
    for item in messages if isinstance(messages, list) else []:
        if not isinstance(item, dict):
            continue
        role, data = hapi._frame(item)
        content = item.get('content')
        if isinstance(content, str):
            try:
                content = json.loads(content)
            except ValueError:
                content = None
        envelope = content.get('content', content) if isinstance(content, dict) else None
        frames.append({'seq': item.get('seq'), 'role': role, 'localId': item.get('localId'),
                       'envelope_type': envelope.get('type') if isinstance(envelope, dict) else None,
                       'type': data.get('type') if isinstance(data, dict) else None,
                       'has_result_text': bool(isinstance(data, dict) and isinstance(data.get('result'), str) and data['result'].strip())})
    return frames



def stage_prompt(args):
    if review.record(args.journal, args.repo, args.pr) is not None:
        raise SystemExit('NOT_PROVEN: choose a fresh isolated PR with no review record')
    author = journal.operation(args.journal, args.author_operation_id)
    actor = owner.require_owner(args.journal, author['task_ref'], 'review prepare', required_role='owner')
    _author, lease = review.author_binding(args.journal, args.repo, args.author_operation_id, actor)
    machine = owner_broker._machine_id(owner_broker._client(), args.machine)
    staged = {}

    def prepare_artifacts(_action, data):
        pull = data['current']
        review_id = review.artifact_identity(actor['task_ref'], data['work_item_id'])
        directory = review.artifact_directory(lease['repo_id'], review_id)
        file = directory / 'review.md'
        resume = directory / ('.b-probe-resume-' + uuid.uuid4().hex)
        header = f'# Isolated B probe\n- 审阅对象：{pull["head_sha"]} → {pull["base_ref"]}\n- 结论：通过\n'
        body = '\n## 验证执行情况\n实际受管Reviewer写入探针。\n## 发现\n仅验证隔离产物协议。\n## 风险与遗留\n不是业务PR审批。\n'
        prompt = ("这是独立非业务审阅最终性验收，不发布、不合并、不读取凭据。请通过真实工具执行下列单次命令，"
                  "等待期间不要结束或回复结果；恢复后自然完成本轮，正常输出实际完成情况（不要伪造协议标记）。\n"
                  "python3 - <<'PY'\nfrom pathlib import Path\nimport time\n"
                  f"file=Path({str(file)!r})\nresume=Path({str(resume)!r})\n"
                  f"file.write_bytes({header.encode()!r})\n"
                  "deadline=time.monotonic()+300\nwhile not resume.exists():\n"
                  "    if time.monotonic()>=deadline: raise RuntimeError('probe gate timeout')\n    time.sleep(1)\n"
                  f"with file.open('ab') as stream: stream.write({body.encode()!r})\n"
                  "PY\n")
        result = bridge_daemon._git_helper('review.prepare', {'repo_id': lease['repo_id'], 'review_id': review_id,
            'base_oid': pull['base_sha'], 'head_oid': pull['head_sha'], 'body': pull['body'], 'prompt': prompt})
        if result['directory'] != str(directory):
            raise SystemExit('NOT_PROVEN: helper directory mismatch')
        staged.update(review_file=str(file), resume_file=str(resume), head=pull['head_sha'], work_item_id=data['work_item_id'])
        return result['directory']

    plan = review.prepare(args.journal, args.repo, args.pr, lease['worktree_path'] if lease['status'] == 'active' else None,
                          machine, repository_root=lease['repo'], author_operation_id=args.author_operation_id,
                          caller=actor, artifacts=prepare_artifacts)
    if plan.get('status') != 'planned' or not staged:
        raise SystemExit('NOT_PROVEN: no fresh managed review plan')
    print(json.dumps(dict(staged, round=plan['round']), ensure_ascii=False))
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--journal', required=True)
    parser.add_argument('--operation-id')
    parser.add_argument('--repo')
    parser.add_argument('--pr', type=int)
    parser.add_argument('--author-operation-id')
    parser.add_argument('--machine')
    parser.add_argument('--stage', choices=('prepare', 'header', 'complete', 'invocation', 'tamper'), required=True)
    parser.add_argument('--header-receipt')
    args = parser.parse_args()
    if args.stage == 'prepare':
        if not args.repo or not args.pr or not args.author_operation_id:
            parser.error('prepare needs --repo, --pr and --author-operation-id')
        return stage_prompt(args)
    if not args.operation_id or args.stage == 'complete' and not args.header_receipt:
        parser.error('evidence stages need --operation-id; complete needs --header-receipt')
    op = journal.operation(args.journal, args.operation_id)
    with closing(journal.connect(args.journal)) as conn:
        plan = conn.execute('SELECT * FROM reviews WHERE operation_id=?', (args.operation_id,)).fetchone()
        if not plan or not review._associated_review(conn, plan, op):
            raise SystemExit('NOT_PROVEN: no exact persisted managed review association')
        plan = dict(plan)
        bound = hapi.managed_operation_binding(conn, op)
        boxes = [dict(row) for row in conn.execute('SELECT * FROM worker_outbox WHERE operation_id=?', (args.operation_id,))]
        events = conn.execute("SELECT COUNT(*) FROM owner_events WHERE event_id=? AND kind='worker_result'",
                              ('worker:' + args.operation_id,)).fetchone()[0]
        summary = journal._worker_summary(conn, op, boxes[0] if len(boxes) == 1 else None)
    observation_error, client = None, None
    try:
        client = owner_broker._client()
        sample = hapi.operation_observation(client, op)
        native_terminal = hapi.review_terminal_evidence(op, sample)
        # Assert the observation independently of the new helper so this same
        # probe can run against the exact base as well as the candidate.
        tail = hapi.dispatch_frames(op, sample)
        reply = hapi._last_result_agent_text(sample['messages'], op['hapi_session_id']) if sample else None
        terminal = None
        if (tail and sample['stable'] and sample['session'].get('thinking') is False and reply and reply.strip()):
            session = sample['session']
            terminal = {'terminal_seq': tail[-1]['seq'], 'terminal_sha256': hapi.digest(json.dumps([
                hapi._session_progress(session, op['hapi_session_id']), session.get('seq'), sample['messages']],
                ensure_ascii=False, sort_keys=True))}
    except (hapi.HapiError, OSError, ValueError, KeyError, TypeError) as exc:
        observation_error = hapi.error_code(exc)
        sample = terminal = native_terminal = reply = None
    text = bridge_daemon._review_artifact(args.journal, plan, 'review', {'task_ref': op['task_ref']})
    sha = hapi.digest(text) if isinstance(text, str) else None
    head_matches = review.artifact_head(text, plan['reviewed_head'])
    accepted = review.accepted_artifact(plan, op)
    # Only compare the accepted runtime result; the exact base cannot accept
    # this turn without native terminal evidence.
    summary_matches = bool(terminal and native_terminal is None and accepted and text is not None
                           and summary == client.safe(review._review_summary(reply, text)))
    session, frames = (sample['session'], frame_receipts(sample['messages'])) if sample else ({}, [])
    if sample is None and client is not None and op['hapi_session_id']:
        # Even a rejected provider shape is valuable Host B evidence. These
        # raw readbacks are diagnostic ONLY and cannot satisfy the gate.
        try:
            endpoint = hapi.session_path(op['hapi_session_id'])
            detail = client.get(endpoint)
            session = detail.get('session', detail) if isinstance(detail, dict) else {}
            page = client.get(endpoint + '/messages')
            frames = frame_receipts(page.get('messages')) if isinstance(page, dict) else []
        except (hapi.HapiError, OSError, ValueError, KeyError, TypeError) as exc:
            observation_error = hapi.error_code(exc)
    if not isinstance(session, dict):
        session = {}
    # No credentials, raw agent messages, artifact contents or draft text.
    receipt = {'stage': args.stage, 'operation_id': op['operation_id'], 'hapi_session_id': op['hapi_session_id'],
               'local_id': op['local_id'], 'native_session_id': op['native_session_id'],
               'caller_hapi_session_id': op['caller_hapi_session_id'], 'caller_owner_epoch': op['caller_owner_epoch'],
               'caller_slot_role': op['caller_slot_role'],
               'reviewed_head': plan['reviewed_head'], 'round': plan['round'], 'managed_binding': bound,
               'validated_sample': sample is not None, 'observation_error': observation_error,
               'active': session.get('active'), 'thinking': session.get('thinking'),
               'backgroundTaskCount': session.get('backgroundTaskCount'), 'frames': frames,
               'matched_dispatch': hapi.dispatch_frames(op, sample) is not None,
               'terminal_seq': terminal['terminal_seq'] if terminal else None,
               'terminal_sha256': terminal['terminal_sha256'] if terminal else None,
               'native_terminal_seq': native_terminal['terminal_seq'] if native_terminal else None,
               'summary_matches': summary_matches,
               'artifact_sha256': sha, 'artifact_head_matches': head_matches,
               'complete_artifact': review.complete_artifact(text, plan['reviewed_head']),
               'operation_state': op['state'], 'review_state': plan['state'],
               'accepted_sha256': accepted['artifact_sha256'] if accepted else None, 'result_events': events,
               'accepted_terminal_sha256': accepted['terminal_sha256'] if accepted else None,
               'outboxes': [{key: box[key] for key in ('operation_id', 'owner_epoch', 'slot_role', 'target_hapi_session_id', 'local_id', 'state')}
                            for box in boxes]}
    if args.stage == 'header':
        passed = bool(bound and receipt['matched_dispatch'] and sha and head_matches and review.parse_verdict(text) == 'approved'
                      and not receipt['complete_artifact'] and terminal is None and op['state'] in journal.LIVE_STATES
                      and plan['state'] == 'dispatched' and not accepted and not boxes and events == 0)
    elif args.stage == 'complete':
        previous = json.loads(Path(args.header_receipt).read_text(encoding='utf-8'))
        same_turn = all(receipt[key] == previous.get(key) for key in ('operation_id', 'hapi_session_id', 'local_id', 'reviewed_head', 'round',
                                                                    'caller_hapi_session_id', 'caller_owner_epoch', 'caller_slot_role'))
        passed = bool(bound and terminal and native_terminal is None and same_turn and previous.get('evidence') == 'STAGE_PASS'
                      and sha != previous.get('artifact_sha256') and head_matches
                      and receipt['complete_artifact'] and accepted and accepted['artifact_sha256'] == sha
                      and accepted['terminal_seq'] == terminal['terminal_seq']
                      and accepted['terminal_sha256'] == terminal['terminal_sha256'] and summary_matches
                      and op['state'] == 'completed' and plan['state'] == 'reviewed' and events == 1 and len(boxes) == 1
                      and boxes[0]['state'] in ('pending', 'queued', 'unknown', 'invoked')
                      and (boxes[0]['owner_epoch'], boxes[0]['slot_role'], boxes[0]['target_hapi_session_id']) ==
                      (op['caller_owner_epoch'], op['caller_slot_role'], op['caller_hapi_session_id']))
    elif args.stage == 'invocation':
        passed = False
        if client is not None and accepted and accepted['artifact_sha256'] == sha and events == 1 and len(boxes) == 1:
            box = boxes[0]
            if (box['state'] == 'invoked' and (box['slot_role'], box['owner_epoch'], box['target_hapi_session_id']) ==
                    (op['caller_slot_role'], op['caller_owner_epoch'], op['caller_hapi_session_id'])):
                lookup = {'hapi_session_id': box['target_hapi_session_id'], 'local_id': box['local_id']}
                try:
                    invocation = hapi.queued_state(client, lookup)
                    owner_sample = hapi.operation_observation(client, lookup)
                    tail = hapi.dispatch_frames(lookup, owner_sample)
                    business_frames = [item for item in frame_receipts(tail) if item['role'] == 'agent'
                                       and item['type'] in ('assistant', 'message', 'result', 'tool_use', 'tool-call')]
                    receipt['owner_invocation'] = invocation
                    receipt['owner_frames'] = frame_receipts(owner_sample['messages']) if owner_sample else []
                    passed = invocation == 'running' and tail is not None and bool(business_frames)
                except (hapi.HapiError, OSError, ValueError, KeyError, TypeError) as exc:
                    receipt['owner_observation_error'] = hapi.error_code(exc)
    else:
        passed = bool(accepted and sha and sha != accepted['artifact_sha256'] and plan['state'] == 'reviewed')
    print(json.dumps(dict(receipt, evidence='STAGE_PASS' if passed else 'NOT_PROVEN'), ensure_ascii=False))
    return 0 if passed else 1


if __name__ == '__main__':
    raise SystemExit(main())
