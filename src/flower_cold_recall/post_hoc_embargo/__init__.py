"""Compatibility alias package for the M8 post-hoc sampling embargo disposition flow.

The canonical implementation lives in :mod:`flower_cold_recall.order_reopen`; this
package re-exports the same facade and contracts under the post-hoc-embargo naming.
"""

from __future__ import annotations

from ..order_reopen.contracts import *  # noqa: F401,F403
from ..order_reopen.contracts import (
    DispositionReport,
    OrderReopenError,
    SamplingEmbargoNotice,
)
from .service import PostHocEmbargoService, PostHocSamplingEmbargoService

__all__ = [
    "PostHocEmbargoService",
    "PostHocSamplingEmbargoService",
    "DispositionReport",
    "SamplingEmbargoNotice",
    "OrderReopenError",
]
