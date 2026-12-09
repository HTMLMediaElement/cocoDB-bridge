"""Explicit Owner escalation; None transport uses the controller's native D2 runs."""

from .base import TransportAdvisorBackend


class OpusClaudeBackend(TransportAdvisorBackend):
    """Legacy ledger identity; existing Claude sessions stay on Claude."""
    advisor = "opus"
    backend_id = "opus_claude"


class OpusCursorBackend(TransportAdvisorBackend):
    advisor = "opus"
    backend_id = "opus_cursor"
