"""Priority 2 Neon adapter; no HAPI connection is made by this module."""

from .base import TransportAdvisorBackend


class HapiAgyBackend(TransportAdvisorBackend):
    advisor = "neon"
    backend_id = "hapi_agy"
