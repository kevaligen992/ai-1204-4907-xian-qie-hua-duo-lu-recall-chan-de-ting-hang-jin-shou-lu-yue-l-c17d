"""Compatibility alias package for the order-reopen disposition facade (M8)."""

from __future__ import annotations

from ..order_reopen.contracts import *  # noqa: F401,F403
from ..order_reopen.contracts import (
    DispositionReport,
    OrderReopenError,
)
from .service import OrderReopenDispositionService

__all__ = ["OrderReopenDispositionService", "DispositionReport", "OrderReopenError"]
