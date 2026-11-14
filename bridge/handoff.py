"""One-channel delivery of held inputs after a hold is released."""

from datetime import datetime, timezone
import hashlib

from bridge import hapi, journal, message


def handoff_text(inputs):
    lines = ["Held inputs after continue:"]
    for item in inputs:
        at = datetime.fromtimestamp(item["received_at"], timezone.utc).isoformat()
        prompt = item["prompt_text"]
        if len(prompt) > 2000:
            prompt = prompt[:2000] + f"… [truncated sha256={item['prompt_sha256']}]"
        lines.append(f"\n- id={item['id']} time={at} source={item['hook_event']} "
                     f"session={item['session_id']} control_seq={item['control_seq']}\n{prompt}")
    return "\n".join(lines)


def deliver(path, task_ref, work_item_id, channel, operation_id=None,
            repo=None, issue=None, client=None, sender=None):
    inputs = journal.pending_inputs(path, task_ref, work_item_id)
    if not inputs:
        return {"status": "nothing_to_deliver", "count": 0}
    text = handoff_text(inputs)
    ids = [item["id"] for item in inputs]
    if channel == "hapi":
        if not operation_id:
            raise ValueError("hapi handoff requires --operation-id")
        op = journal.operation(path, operation_id)
        if (op["task_ref"], op["work_item_id"]) != (task_ref, work_item_id):
            raise ValueError("operation belongs to another work item")
        if not op["hapi_session_id"]:
            raise ValueError("operation has no HAPI session ID")
        local_id = "cocodb-handoff-" + hashlib.sha256(
            ",".join(map(str, ids)).encode()).hexdigest()
        delivery_op = {**op, "local_id": local_id}
        status = hapi._send(path, client or hapi.Client(), delivery_op, text, handoff=True)
        ref = f"hapi:{operation_id}:{local_id}"
    elif channel == "issue":
        if not repo or not issue:
            raise ValueError("issue handoff requires --repo and --issue")
        result = message.send(path, repo, issue, "control", "discussion", text,
                              operation_id, sender=sender)
        status = result["status"]
        ref = f"issue:{repo}#{issue}:{result['comment_id']}"
    else:
        raise ValueError("invalid handoff channel")
    if status == "sent":
        journal.mark_delivered(path, ids, ref)
    return {"status": status, "count": len(ids), "delivery_ref": ref if status == "sent" else None}
