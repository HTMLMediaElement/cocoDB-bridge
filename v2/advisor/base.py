"""Decision-only topic contract shared by all advisor backends.

The Owner persists conclusions/handoffs and decides when to close or start a
new generation. Transports do not dispatch execution or send external posts.
"""

from dataclasses import asdict, dataclass, replace
import re
from typing import Literal, Protocol, runtime_checkable


GEMINI_APP = "https://gemini.google.com/app"
_GEMINI_CHAT = re.compile(r"(?:https://gemini\.google\.com)?/app/[A-Za-z0-9_-]{1,128}\Z")


def gemini_chat_url(value: str) -> str:
    """Only a canonical chat URL (or its /app/ path), never arbitrary navigation."""
    if not _GEMINI_CHAT.fullmatch(value) or "--" in value:
        raise ValueError("invalid Gemini chat session identity")
    return value if value.startswith("https://") else "https://gemini.google.com" + value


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
        def safe_token(value):
            return bool(re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:-]*", value)) and "--" not in value

        if not all(safe_token(value) for value in (self.advisor, self.backend)):
            raise ValueError("advisor metadata values must be HTML-comment-safe tokens")
        if not safe_token(self.session):
            if self.backend != "webui_playwright":
                raise ValueError("advisor session metadata must be an HTML-comment-safe token")
            gemini_chat_url(self.session)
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
        # Only the adapter may add routing metadata; model text is not an
        # authority for HTML routing/operation markers.
        def visible(value):
            return value.replace("<!--", "&lt;!--")

        sections = ["**Conclusion**\n\n" + visible(self.answer.conclusion)]
        if self.answer.evidence:
            sections.append("**Evidence**\n\n" + "\n".join(f"- {visible(item)}" for item in self.answer.evidence))
        if self.answer.pending:
            sections.append("**Pending**\n\n" + "\n".join(f"- {visible(item)}" for item in self.answer.pending))
        sections.append(self.session.metadata.to_html_comment())
        return "\n\n".join(sections)


    def record(self):
        return asdict(self)

    @classmethod
    def from_record(cls, record):
        session = record["session"]
        answer = record["answer"]
        return cls(AdvisorSession(AdvisorTopic(**session["topic"]), AdvisorMetadata(**session["metadata"])),
                   AdvisorAnswer(answer["conclusion"], tuple(answer.get("evidence", ())),
                                 tuple(answer.get("pending", ()))))


class AdvisorUnavailableError(RuntimeError):
    """A sanitized, non-replayed advisor failure. submitted=False proves no input was sent."""

    code = "unavailable"

    def __init__(self, detail="advisor unavailable", *, submitted=None):
        super().__init__(detail)
        self.submitted = submitted


class AuthRequiredError(AdvisorUnavailableError):
    code = "auth_required"


class UnconfirmedCloseError(AdvisorUnavailableError):
    code = "close_unconfirmed"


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
    closure (archive/stop for HAPI); only explicit True confirms it. An
    uncertain stop returns False or raises instead.
    """

    def start(self, topic: AdvisorTopic) -> tuple[str, AdvisorAnswer]: ...

    def reply(self, session_id: str, question: str) -> AdvisorAnswer: ...

    def close(self, session_id: str) -> bool: ...


class TransportAdvisorBackend:
    """Thin adapter: session identity is passed through, not re-dispatched."""

    advisor: str
    backend_id: str

    def __init__(self, transport: AdvisorTransport | None):
        self._transport = transport

    @property
    def native_runs(self) -> bool:
        """A native binding uses the controller's existing D2 run protocol."""
        return self._transport is None

    def _require_transport(self) -> AdvisorTransport:
        if self._transport is None:
            raise AdvisorUnavailableError("native advisor requires the controller run protocol", submitted=False)
        return self._transport

    def _require_owned_session(self, session: AdvisorSession) -> AdvisorMetadata:
        metadata = session.metadata
        if (metadata.advisor, metadata.backend) != (self.advisor, self.backend_id):
            raise ValueError("session belongs to another advisor backend")
        return metadata

    def start_topic(self, topic: AdvisorTopic) -> AdvisorReply:
        session_id, answer = self._require_transport().start(topic)
        metadata = AdvisorMetadata(self.advisor, self.backend_id, session_id)
        return AdvisorReply(AdvisorSession(topic, metadata), answer)

    def reply_topic(self, session: AdvisorSession, question: str) -> AdvisorReply:
        metadata = self._require_owned_session(session)
        if metadata.status == "closed":
            raise TopicClosedError("the Owner must start a new topic generation")
        return AdvisorReply(session, self._require_transport().reply(metadata.session, question))

    def close_topic(self, session: AdvisorSession) -> AdvisorSession:
        metadata = self._require_owned_session(session)
        if metadata.status == "closed":
            return session
        if self._require_transport().close(metadata.session) is not True:
            raise UnconfirmedCloseError("advisor transport did not confirm stop")
        return replace(session, metadata=replace(metadata, status="closed"))
