"""M8 order_reopen · post-hoc sampling embargo order reopen & current-recall backfill.

Public facade for the eighth bounded subsystem.  Dependency direction stays DAG-safe:
M8 consumes M1 (floral_query_matcher), M2 (hybrid_flower_fusion via M6), M3
(flight_route_gate), M4 (vase_life_embargo), M5 (packing_quota_filter), M6
(bouquet_recall_ranker) and M7 (floral_drop_ledger), plus ``core`` — no upstream
module imports M8.
"""

from __future__ import annotations

from .contracts import (
    BACKFILL_OK,
    BACKFILL_PENDING,
    BOUNDARY_KEEP,
    BOUNDARY_REOPEN,
    BOUNDARY_RULE_VERSION,
    CONFIRMATION_ACTIVE,
    CONFIRMATION_SUPERSEDED,
    DEFAULT_SCOPE_MODE,
    EVAL_EMPTY,
    EVAL_OK,
    EVAL_STALE,
    LOSS_CATEGORY_POST_HOC_SAMPLING_EMBARGO,
    ORDER_STAGES,
    OUTBOUND_STAGES,
    SCOPE_ALIASES,
    SCOPE_MODES,
    SCOPE_PRE_OUTBOUND_GATE,
    SCOPE_WIDE_BATCH_TRACE,
    STAGE_CONFIRMED,
    STAGE_DELIVERED,
    STAGE_OUTBOUND,
    STAGE_SCHEDULED,
    STATE_KEPT,
    STATE_PENDING_DISPOSITION,
    STATE_REOPENED_CONFIRMED,
    STATE_REOPENED_PENDING,
    REASON_ALREADY_OUTBOUND_RETAIN,
    REASON_NO_COVERAGE,
    REASON_PRE_OUTBOUND_REOPEN,
    REASON_WIDE_SAME_BATCH_TRACE,
    FAIL_EMPTY_RECALL_POOL,
    FAIL_NO_REPLACEMENT_OUTSIDE_AFFECTED,
    FAIL_ZERO_DELIVERABLE,
    BackfillOutcome,
    BoundaryDecision,
    ConfirmedOrder,
    ConfirmedOrderLine,
    ConfirmationRecord,
    CoverageEvidence,
    DispositionReport,
    OrderDispositionOutcome,
    OrderLossRecord,
    OrderReopenError,
    OrderReopenExportReceipt,
    SamplingEmbargoNotice,
    ScopeComparison,
    normalize_scope_mode,
)
from .reopen_store import OrderReopenStore
from .service import OrderReopenService

# Descriptive class aliases for alternative entry-point vocabularies.
OrderReopenDispositionService = OrderReopenService
PostHocEmbargoOrderService = OrderReopenService
SamplingEmbargoDispositionService = OrderReopenService
ConfirmedOrderReopenService = OrderReopenService
OrderBackfillService = OrderReopenService

__all__ = [
    "OrderReopenService",
    "OrderReopenDispositionService",
    "PostHocEmbargoOrderService",
    "SamplingEmbargoDispositionService",
    "ConfirmedOrderReopenService",
    "OrderBackfillService",
    "OrderReopenStore",
    "OrderReopenError",
    "ConfirmedOrder",
    "ConfirmedOrderLine",
    "SamplingEmbargoNotice",
    "CoverageEvidence",
    "BoundaryDecision",
    "ScopeComparison",
    "BackfillOutcome",
    "ConfirmationRecord",
    "OrderLossRecord",
    "OrderDispositionOutcome",
    "DispositionReport",
    "OrderReopenExportReceipt",
    "normalize_scope_mode",
    "BOUNDARY_KEEP",
    "BOUNDARY_REOPEN",
    "BOUNDARY_RULE_VERSION",
    "CONFIRMATION_ACTIVE",
    "CONFIRMATION_SUPERSEDED",
    "BACKFILL_OK",
    "BACKFILL_PENDING",
    "DEFAULT_SCOPE_MODE",
    "EVAL_EMPTY",
    "EVAL_OK",
    "EVAL_STALE",
    "LOSS_CATEGORY_POST_HOC_SAMPLING_EMBARGO",
    "ORDER_STAGES",
    "OUTBOUND_STAGES",
    "SCOPE_ALIASES",
    "SCOPE_MODES",
    "SCOPE_PRE_OUTBOUND_GATE",
    "SCOPE_WIDE_BATCH_TRACE",
    "STAGE_CONFIRMED",
    "STAGE_DELIVERED",
    "STAGE_OUTBOUND",
    "STAGE_SCHEDULED",
    "STATE_KEPT",
    "STATE_PENDING_DISPOSITION",
    "STATE_REOPENED_CONFIRMED",
    "STATE_REOPENED_PENDING",
    "REASON_ALREADY_OUTBOUND_RETAIN",
    "REASON_NO_COVERAGE",
    "REASON_PRE_OUTBOUND_REOPEN",
    "REASON_WIDE_SAME_BATCH_TRACE",
    "FAIL_EMPTY_RECALL_POOL",
    "FAIL_NO_REPLACEMENT_OUTSIDE_AFFECTED",
    "FAIL_ZERO_DELIVERABLE",
]
