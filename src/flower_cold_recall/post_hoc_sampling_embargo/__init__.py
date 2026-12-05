"""Compatibility alias package for post-hoc sampling embargo disposition (M8)."""

from __future__ import annotations

from ..order_reopen.contracts import *  # noqa: F401,F403
from .service import PostHocSamplingEmbargoService

__all__ = ["PostHocSamplingEmbargoService"]
