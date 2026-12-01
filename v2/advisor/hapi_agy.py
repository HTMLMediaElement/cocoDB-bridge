"""Priority 2 Neon adapter; None transport selects the controller's native D2 runs."""

from .base import TransportAdvisorBackend


class HapiAgyBackend(TransportAdvisorBackend):
    advisor = "neon"
    backend_id = "hapi_agy"
