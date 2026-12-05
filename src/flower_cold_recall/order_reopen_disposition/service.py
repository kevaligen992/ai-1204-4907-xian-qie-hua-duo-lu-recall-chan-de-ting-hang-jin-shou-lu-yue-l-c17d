"""Order reopen disposition service alias module (canonical implementation: order_reopen)."""

from __future__ import annotations

from ..order_reopen.service import OrderReopenService

OrderReopenDispositionService = OrderReopenService
OrderReopenDisposition = OrderReopenService

__all__ = ["OrderReopenService", "OrderReopenDispositionService", "OrderReopenDisposition"]
