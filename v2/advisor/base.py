"""Decision-only topic contract shared by all advisor backends.

The Owner persists conclusions/handoffs and decides when to close or start a
new generation. Transports do not dispatch execution or send external posts.
"""

from dataclasses import dataclass, replace
import re
from typing import Literal, Protocol, runtime_checkable


@dataclass(frozen=True)
class AdvisorTopic:
    subject: str
    context: str
    question: str


@dataclass(frozen=True)
class AdvisorMetadata:
    advisor: str
    backend: str
    session: str
    status: Literal["open", "closed"] = "open"

    def __post_init__(self):
        for value in (self.advisor, self.backend, self.session):
            if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:-]*", value) or "--" in value:
                raise ValueError("advisor metadata values must be HTML-comment-safe tokens")
        if self.status not in ("open", "closed"):
            raise ValueError("invalid advisor status")

    def to_html_comment(self) -> str:
        status = " status=closed" if self.status == "closed" else ""
        return f"<!-- advisor={self.advisor} backend={self.backend} session={self.session}{status} -->"


@dataclass(frozen=True)
class AdvisorSession:
    topic: AdvisorTopic
    metadata: AdvisorMetadata


@dataclass(frozen=True)
class AdvisorAnswer:
    conclusion: str
    evidence: tuple[str, ...] = ()
    pending: tuple[str, ...] = ()


@dataclass(frozen=True)
class AdvisorReply:
    session: AdvisorSession
    answer: AdvisorAnswer

    def to_comment(self) -> str:
        sections = ["**Conclusion**\n\n" + self.answer.conclusion]
        if self.answer.evidence:
            sections.append("**Evidence**\n\n" + "\n".join(f"- {item}" for item in self.answer.evidence))
        if self.answer.pending:
            sections.append("**Pending**\n\n" + "\n".join(f"- {item}" for item in self.answer.pending))
        sections.append(self.session.metadata.to_html_comment())
        return "\n\n".join(sections)


class TopicClosedError(RuntimeError):
    """Closed metadata means a new generation, never a resume."""


@runtime_checkable
class AdvisorBackend(Protocol):
    advisor: str
    backend_id: str

    def start_topic(self, topic: AdvisorTopic) -> AdvisorReply: ...

    def reply_topic(self, session: AdvisorSession, question: str) -> AdvisorReply: ...

    def close_topic(self, session: AdvisorSession) -> AdvisorSession: ...


class AdvisorTransport(Protocol):
    """Injected transport; real HAPI implementations must use D2 facts.

    start/reply return a correlated result, or raise on uncertainty. reply
    must not resume an archived session. close returns only after confirmed
    closure (archive/stop for HAPI); an uncertain stop raises instead.
    """

    def start(self, topic: AdvisorTopic) -> tuple[str, AdvisorAnswer]: ...

    def reply(self, session_id: str, question: str) -> AdvisorAnswer: ...

    def close(self, session_id: str) -> None: ...


class TransportAdvisorBackend:
    """Thin adapter: session identity is passed through, not re-dispatched."""

    advisor: str
    backend_id: str

    def __init__(self, transport: AdvisorTransport):
        self._transport = transport

    def _require_owned_session(self, session: AdvisorSession) -> AdvisorMetadata:
        metadata = session.metadata
        if (metadata.advisor, metadata.backend) != (self.advisor, self.backend_id):
            raise ValueError("session belongs to another advisor backend")
        return metadata

    def start_topic(self, topic: AdvisorTopic) -> AdvisorReply:
        session_id, answer = self._transport.start(topic)
        metadata = AdvisorMetadata(self.advisor, self.backend_id, session_id)
        return AdvisorReply(AdvisorSession(topic, metadata), answer)

    def reply_topic(self, session: AdvisorSession, question: str) -> AdvisorReply:
        metadata = self._require_owned_session(session)
        if metadata.status == "closed":
            raise TopicClosedError("the Owner must start a new topic generation")
        return AdvisorReply(session, self._transport.reply(metadata.session, question))

    def close_topic(self, session: AdvisorSession) -> AdvisorSession:
        metadata = self._require_owned_session(session)
        if metadata.status == "closed":
            return session
        self._transport.close(metadata.session)
        return replace(session, metadata=replace(metadata, status="closed"))
