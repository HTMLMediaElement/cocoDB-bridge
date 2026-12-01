"""Explicit Owner escalation; None transport uses the controller's native D2 runs."""

from .base import TransportAdvisorBackend


class OpusClaudeBackend(TransportAdvisorBackend):
    advisor = "opus"
    backend_id = "opus_claude"
