"""Sampling embargo service alias module (canonical implementation: order_reopen)."""

from __future__ import annotations

from ..order_reopen.service import OrderReopenService

SamplingEmbargoService = OrderReopenService
SamplingEmbargoDispositionService = OrderReopenService
SamplingInspectionEmbargoService = OrderReopenService

__all__ = [
    "OrderReopenService",
    "SamplingEmbargoService",
    "SamplingEmbargoDispositionService",
    "SamplingInspectionEmbargoService",
]
