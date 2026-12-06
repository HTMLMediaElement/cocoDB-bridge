"""Choose a backend for a new topic; existing topics keep their identity."""

from typing import Iterable

from .base import AdvisorBackend, AdvisorSession, AdvisorUnavailableError


NEON_BACKENDS = ("hapi_agy",)
NEON_PRIORITY = ("hapi_agy",)


class BackendUnavailableError(AdvisorUnavailableError):
    pass


class AdvisorSelector:
    def __init__(self, backends: Iterable[AdvisorBackend]):
        self._backends: dict[str, AdvisorBackend] = {}
        for backend in backends:
            if backend.backend_id in self._backends:
                raise ValueError(f"duplicate backend: {backend.backend_id}")
            self._backends[backend.backend_id] = backend

    def select_neon(
        self, *, priority: Iterable[str] = NEON_PRIORITY, unavailable: Iterable[str] = ()
    ) -> AdvisorBackend:
        """Use current configuration/known availability, before a start.

        Never catch a dispatch error and replay a topic on another backend.
        The caller can hot-change priority for subsequent new topics.
        """
        priority = tuple(priority)
        if any(backend_id not in NEON_BACKENDS for backend_id in priority):
            raise BackendUnavailableError("unsupported Neon backend", submitted=False)
        unavailable_ids = set(unavailable)
        for backend_id in priority:
            backend = self._backends.get(backend_id)
            if backend is not None and backend.advisor == "neon" and backend_id not in unavailable_ids:
                return backend
        raise BackendUnavailableError("no available configured Neon backend")

    def select_opus(self) -> AdvisorBackend:
        """Only the Owner calls this after preparing the topic handoff."""
        backend = self._backends.get("opus_claude")
        if backend is None or backend.advisor != "opus":
            raise BackendUnavailableError("Opus backup is not configured")
        return backend

    def for_session(self, session: AdvisorSession) -> AdvisorBackend:
        metadata = session.metadata
        return self.for_identity(metadata.advisor, metadata.backend)

    def for_identity(self, advisor, backend_id) -> AdvisorBackend:
        backend = self._backends.get(backend_id)
        if backend is None or backend.advisor != advisor:
            raise BackendUnavailableError(f"session backend {backend_id} is not configured", submitted=False)
        return backend
