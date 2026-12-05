"""Compatibility alias package for order recall-and-reopen disposition (M8)."""

from __future__ import annotations

from ..order_reopen.contracts import *  # noqa: F401,F403
from .service import OrderRecallReopenService

__all__ = ["OrderRecallReopenService"]
