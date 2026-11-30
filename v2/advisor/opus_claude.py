"""Explicit Owner escalation for a topic handoff, not an automatic failover."""

from .base import TransportAdvisorBackend


class OpusClaudeBackend(TransportAdvisorBackend):
    advisor = "opus"
    backend_id = "opus_claude"
