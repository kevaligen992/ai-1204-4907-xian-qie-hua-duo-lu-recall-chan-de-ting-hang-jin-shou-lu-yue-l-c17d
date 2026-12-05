"""Order recall/reopen service alias module (canonical implementation: order_reopen)."""

from __future__ import annotations

from ..order_reopen.service import OrderReopenService

OrderRecallReopenService = OrderReopenService
OrderRecallReopen = OrderReopenService

__all__ = ["OrderReopenService", "OrderRecallReopenService", "OrderRecallReopen"]
