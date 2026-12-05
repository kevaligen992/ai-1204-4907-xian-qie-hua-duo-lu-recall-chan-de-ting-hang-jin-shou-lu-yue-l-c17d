"""Confirmed order recall/reopen service alias module (canonical: order_reopen)."""

from __future__ import annotations

from ..order_reopen.service import OrderReopenService

ConfirmedOrderRecallService = OrderReopenService
ConfirmedOrderReopenService = OrderReopenService
OrderIssuanceEmbargoService = OrderReopenService

__all__ = [
    "OrderReopenService",
    "ConfirmedOrderRecallService",
    "ConfirmedOrderReopenService",
    "OrderIssuanceEmbargoService",
]
