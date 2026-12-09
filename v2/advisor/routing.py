"""Advisor bindings in the existing run ledger; no extra table or native lifecycle."""
from dataclasses import asdict

from .base import AdvisorAnswer, AdvisorMetadata, AdvisorReply, AdvisorSession, AdvisorTopic
from ..hapi_client import envelope

MANAGED_BACKENDS = frozenset({"hapi_agy", "opus_claude", "opus_cursor"})
NATIVE_AGENTS = {"hapi_agy": "agy", "opus_claude": "claude", "opus_cursor": "cursor"}


def plan_for(origin):
    return (origin.get("spawn") or {}).get("_advisor") if origin else None


def make_plan(backend, topic):
    return {"advisor": backend.advisor, "backend": backend.backend_id,
            "native": bool(getattr(backend, "native_runs", False)), "topic": asdict(topic)}


def session_for(origin, *, closed=False):
    plan = plan_for(origin)
    if not plan or not origin["session_id"]:
        raise ValueError("advisor generation has no confirmed session")
    return AdvisorSession(AdvisorTopic(**plan["topic"]),
                          AdvisorMetadata(plan["advisor"], plan["backend"], origin["session_id"],
                                          "closed" if closed else "open"))


def matches_session(origin, meta):
    if not plan_for(origin) or not origin["session_id"]:
        return False
    expected = session_for(origin).metadata
    return (meta.get("advisor"), meta.get("backend"), meta.get("session")) == (
        expected.advisor, expected.backend, expected.session)


def external_spawn(plan):
    # Store.reserve_dispatch already provides the generation, idempotency and
    # input-slot transaction. A non-HAPI provider has no native directory or
    # machine; the controller recognizes this explicit descriptor before D2.
    return {"directory": None, "machine": None, "_advisor": plan}


def native_spec(spec):
    return {key: value for key, value in spec.items() if key != "_advisor"}


def native_answer(evidence):
    """Extract only native, attributable final text; never infer success from prose."""
    texts = []
    for row in evidence.get("outputs", []):
        body = envelope(row).get("content") or {}
        data = body.get("data") or {}
        if (data.get("is_error") or data.get("type") == "error" or data.get("error")
                or data.get("subtype") == "api_error"):
            return None
        text = None
        if body.get("type") == "text":
            text = body.get("text")
        elif data.get("type") == "agy_message":
            text = data.get("content")
        elif data.get("type") == "result":
            text = data.get("result")
        elif data.get("type") == "message":
            text = data.get("message")
        elif data.get("type") == "assistant":
            message = data.get("message")
            text = message.get("content") if isinstance(message, dict) else message
            if isinstance(text, list):
                text = "\n".join(block.get("text", "") for block in text
                                 if isinstance(block, dict) and block.get("type") == "text")
        if isinstance(text, str) and text.strip():
            texts.append(text.strip())
    return AdvisorAnswer(texts[-1]) if texts else None


def verified_reply(record, origin, *, first=False):
    reply = AdvisorReply.from_record(record)
    plan = plan_for(origin)
    meta = reply.session.metadata
    if (meta.status != "open" or (meta.advisor, meta.backend) != (plan["advisor"], plan["backend"])
            or reply.session.topic != AdvisorTopic(**plan["topic"])
            or (not first and meta.session != origin["session_id"])
            or not reply.answer.conclusion.strip()):
        raise ValueError("advisor reply identity or text is unconfirmed")
    return reply
