"""Post-hoc sampling embargo service alias module (canonical: order_reopen)."""

from __future__ import annotations

from ..order_reopen.service import OrderReopenService

PostHocSamplingEmbargoService = OrderReopenService
PostHocSamplingEmbargo = OrderReopenService
SamplingPostEmbargoService = OrderReopenService

__all__ = [
    "OrderReopenService",
    "PostHocSamplingEmbargoService",
    "PostHocSamplingEmbargo",
    "SamplingPostEmbargoService",
]
