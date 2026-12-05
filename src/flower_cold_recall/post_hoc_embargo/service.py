"""Post-hoc embargo service alias module (canonical implementation: order_reopen)."""

from __future__ import annotations

from ..order_reopen.service import OrderReopenService

PostHocEmbargoService = OrderReopenService
PostHocSamplingEmbargoService = OrderReopenService
PostHocEmbargoDispositionService = OrderReopenService

__all__ = [
    "OrderReopenService",
    "PostHocEmbargoService",
    "PostHocSamplingEmbargoService",
    "PostHocEmbargoDispositionService",
]
