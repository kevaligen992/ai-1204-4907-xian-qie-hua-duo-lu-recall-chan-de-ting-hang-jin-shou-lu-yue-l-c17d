"""Compatibility alias package for sampling-inspection embargo disposition (M8)."""

from __future__ import annotations

from ..order_reopen.contracts import *  # noqa: F401,F403
from .service import SamplingEmbargoService, SamplingEmbargoDispositionService

__all__ = ["SamplingEmbargoService", "SamplingEmbargoDispositionService"]
