"""Explicit data contracts for M8 post-hoc sampling embargo order reopen & backfill disposition.

The entry point lets the order-issuance / drop-ledger flow handle *retrospective*
sampling embargoes (事后抽检禁售): a sampling inspection after orders are confirmed
issues a trace window that may cover batches already allocated to confirmed flower
orders.  The module produces a reviewable reopen-vs-keep boundary, reopens only the
boundary-selected orders, and backfills every reopened order strictly from the
*current* recall pipeline bound to a versioned fact fingerprint bundle.

Idempotency contract
--------------------
All persisted identity keys are deterministic functions of
``(order_id, fact_digest)`` (plus line/notice for loss rows).  Re-running the same
order against the same fact set upserts the same decision / evaluation / confirmation
/ loss batch and never inserts duplicate rows.  When embargo or flight rules (or the
notice set / scope / as-of) change, ``fact_digest`` changes and every prior backfill
judgement is marked ``STALE_INVALIDATED``; old and new facts are never mixed.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

# ---------------------------------------------------------------------------
# Lifecycle / disposition status codes (uppercase snake codes, M-series style)
# ---------------------------------------------------------------------------

#: Order fulfillment stage carried by the confirmed-order master record.
STAGE_CONFIRMED = "CONFIRMED"      # 已出单确认，尚未排产
STAGE_SCHEDULED = "SCHEDULED"      # 已同批排产，尚未出库
STAGE_OUTBOUND = "OUTBOUND"        # 已出库
STAGE_DELIVERED = "DELIVERED"      # 已交付（终态）
ORDER_STAGES: tuple[str, ...] = (
    STAGE_CONFIRMED,
    STAGE_SCHEDULED,
    STAGE_OUTBOUND,
    STAGE_DELIVERED,
)
OUTBOUND_STAGES: frozenset[str] = frozenset({STAGE_OUTBOUND, STAGE_DELIVERED})

#: Reviewable boundary actions (重开 / 保留).
BOUNDARY_REOPEN = "REOPEN"
BOUNDARY_KEEP = "KEEP"

#: Boundary scope policies — the wide/narrow withdrawal trade-off is explicit.
SCOPE_WIDE_BATCH_TRACE = "WIDE_BATCH_TRACE"
SCOPE_PRE_OUTBOUND_GATE = "PRE_OUTBOUND_GATE"
SCOPE_MODES: tuple[str, ...] = (SCOPE_WIDE_BATCH_TRACE, SCOPE_PRE_OUTBOUND_GATE)
DEFAULT_SCOPE_MODE = SCOPE_PRE_OUTBOUND_GATE

#: Tolerant aliases accepted in request payloads.
SCOPE_ALIASES: dict[str, str] = {
    "WIDE": SCOPE_WIDE_BATCH_TRACE,
    "WIDE_SCOPE": SCOPE_WIDE_BATCH_TRACE,
    "WIDE_BATCH": SCOPE_WIDE_BATCH_TRACE,
    "BATCH_WIDE": SCOPE_WIDE_BATCH_TRACE,
    "BATCH_TRACE": SCOPE_WIDE_BATCH_TRACE,
    "BROAD": SCOPE_WIDE_BATCH_TRACE,
    "NARROW": SCOPE_PRE_OUTBOUND_GATE,
    "NARROW_SCOPE": SCOPE_PRE_OUTBOUND_GATE,
    "PRE_OUTBOUND": SCOPE_PRE_OUTBOUND_GATE,
    "OUTBOUND_GATE": SCOPE_PRE_OUTBOUND_GATE,
    "STRICT": SCOPE_PRE_OUTBOUND_GATE,
    "DELIVERY_FIRST": SCOPE_PRE_OUTBOUND_GATE,
}

BOUNDARY_RULE_VERSION = "ORDER-BOUNDARY-RULE-v1"

#: Boundary reason codes (auditable, stable).
REASON_NO_COVERAGE = "NO_EMBARGO_COVERAGE"
REASON_WIDE_SAME_BATCH_TRACE = "WIDE_SAME_BATCH_TRACE_REOPEN"
REASON_PRE_OUTBOUND_REOPEN = "PRE_OUTBOUND_NOT_SHIPPED_REOPEN"
REASON_ALREADY_OUTBOUND_RETAIN = "ALREADY_OUTBOUND_RETAIN_TRACE"

#: Backfill evaluation / outcome statuses.
BACKFILL_OK = "BACKFILLED"          # current recall produced a valid replacement and it is confirmed
BACKFILL_PENDING = "PENDING"        # reopen decided but current recall cannot backfill -> stays pending
EVAL_OK = "EVALUATED_OK"
EVAL_EMPTY = "EVALUATED_EMPTY"
EVAL_STALE = "STALE_INVALIDATED"

#: Confirmation record status.
CONFIRMATION_ACTIVE = "CONFIRMED"
CONFIRMATION_SUPERSEDED = "SUPERSEDED_STALE"

#: Order-level disposition state (the single status a caller should read).
STATE_PENDING_DISPOSITION = "PENDING_DISPOSITION"
STATE_KEPT = "KEPT"                         # boundary kept the original confirmed order
STATE_REOPENED_PENDING = "REOPENED_PENDING"  # 重开且补位失败/未完成：保持待处理
STATE_REOPENED_CONFIRMED = "REOPENED_CONFIRMED"  # 重开且仅以当前召回补位确认

#: New order-level loss category (distinct from M7 recall drop categories).
LOSS_CATEGORY_POST_HOC_SAMPLING_EMBARGO = "POST_HOC_SAMPLING_EMBARGO"

#: Backfill failure reason codes.
FAIL_EMPTY_RECALL_POOL = "EMPTY_RECALL_POOL"
FAIL_ZERO_DELIVERABLE = "ZERO_DELIVERABLE_AFTER_GATES"
FAIL_NO_REPLACEMENT_OUTSIDE_AFFECTED = "NO_REPLACEMENT_OUTSIDE_AFFECTED_BATCHES"
FAIL_INVALID_REQUEST = "INVALID_BACKFILL_REQUEST"


class OrderReopenError(ValueError):
    """Raised when an order-reopen disposition request is structurally invalid."""


def normalize_scope_mode(raw: Any) -> str:
    """Map user-facing scope tokens to the canonical boundary scope mode."""
    if raw is None:
        return DEFAULT_SCOPE_MODE
    token = str(raw).strip().upper().replace("-", "_").replace(" ", "_")
    if token in SCOPE_MODES:
        return token
    if token in SCOPE_ALIASES:
        return SCOPE_ALIASES[token]
    raise OrderReopenError(
        f"Unknown boundary scope_mode {raw!r}; expected one of {SCOPE_MODES} "
        f"or aliases WIDE/NARROW"
    )


def _as_str_tuple(raw: Any) -> tuple[str, ...]:
    if raw is None:
        return ()
    if isinstance(raw, str):
        return tuple(x.strip() for x in raw.split(",") if x.strip())
    return tuple(str(x) for x in raw if str(x).strip())


def _as_float_tuple(raw: Any) -> tuple[float, ...]:
    if not raw:
        return ()
    return tuple(float(v) for v in raw)


@dataclass(frozen=True)
class ConfirmedOrderLine:
    """One allocated batch line on a confirmed flower order (花单行)."""

    line_id: str
    lot_id: str
    cultivar_code: str
    stems: int
    line_seq: int = 0
    allocated_ts: str | None = None

    @classmethod
    def from_dict(cls, raw: dict[str, Any], *, order_id: str, seq: int) -> "ConfirmedOrderLine":
        lot_id = str(raw.get("lot_id") or raw.get("batch_id") or raw.get("lot") or "")
        if not lot_id:
            raise OrderReopenError(f"Order {order_id} line {seq} is missing lot_id")
        line_id = str(
            raw.get("line_id")
            or raw.get("id")
            or raw.get("order_line_id")
            or f"L-{order_id}-{seq:02d}-{lot_id}"
        )
        stems_raw = raw.get("stems", raw.get("stem_count", raw.get("quantity", raw.get("requested_stems", 0))))
        return cls(
            line_id=line_id,
            lot_id=lot_id,
            cultivar_code=str(raw.get("cultivar_code") or raw.get("cultivar") or ""),
            stems=int(stems_raw or 0),
            line_seq=int(raw.get("line_seq", seq)),
            allocated_ts=raw.get("allocated_ts") or raw.get("allocation_ts"),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "line_id": self.line_id,
            "lot_id": self.lot_id,
            "cultivar_code": self.cultivar_code,
            "stems": self.stems,
            "line_seq": self.line_seq,
            "allocated_ts": self.allocated_ts,
        }


@dataclass(frozen=True)
class ConfirmedOrder:
    """A confirmed flower sourcing order (已确认花单) with its allocated batch lines."""

    order_id: str
    florist_id: str
    dest_hub: str
    query_text: str
    preferred_colors: tuple[str, ...]
    requested_stems: int
    min_vase_hours: float
    query_vec: tuple[float, ...]
    confirmed_ts: str
    stage: str = STAGE_CONFIRMED
    scheduled_ts: str | None = None
    outbound_ts: str | None = None
    outbound_actual_ts: str | None = None
    sourcing_query_id: str | None = None
    lines: tuple[ConfirmedOrderLine, ...] = field(default_factory=tuple)
    raw_payload: dict[str, Any] = field(default_factory=dict, compare=False)

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "ConfirmedOrder":
        order_id = str(raw.get("order_id") or raw.get("id") or raw.get("order_no") or "")
        if not order_id:
            raise OrderReopenError("Confirmed order is missing order_id")
        dest_hub = str(raw.get("dest_hub") or raw.get("destination_hub") or raw.get("dest") or "")
        if not dest_hub:
            raise OrderReopenError(f"Order {order_id} is missing dest_hub")
        confirmed_ts = str(
            raw.get("confirmed_ts")
            or raw.get("order_ts")
            or raw.get("created_at")
            or raw.get("issued_at")
            or raw.get("confirm_ts")
            or ""
        )
        if not confirmed_ts:
            raise OrderReopenError(f"Order {order_id} is missing confirmed_ts/order_ts")

        line_payloads = raw.get("lines") or raw.get("order_lines") or raw.get("items") or ()
        lines = tuple(
            ConfirmedOrderLine.from_dict(item if isinstance(item, dict) else {"lot_id": item},
                                         order_id=order_id, seq=idx)
            for idx, item in enumerate(line_payloads, start=1)
        )
        # Tolerate a flat single-lot order payload.
        if not lines and (raw.get("lot_id") or raw.get("batch_id")):
            lines = (
                ConfirmedOrderLine.from_dict(raw, order_id=order_id, seq=1),
            )

        requested = raw.get("requested_stems", raw.get("stems", raw.get("quantity")))
        if requested is None:
            requested = sum(line.stems for line in lines)
        stage = str(raw.get("stage") or raw.get("status") or STAGE_CONFIRMED).strip().upper()
        # Normalize common Chinese / alias stage tokens.
        stage = {
            "已确认": STAGE_CONFIRMED,
            "确认": STAGE_CONFIRMED,
            "已排产": STAGE_SCHEDULED,
            "排产": STAGE_SCHEDULED,
            "SCHEDULED_PRODUCTION": STAGE_SCHEDULED,
            "已出库": STAGE_OUTBOUND,
            "出库": STAGE_OUTBOUND,
            "OUT": STAGE_OUTBOUND,
            "SHIPPED": STAGE_OUTBOUND,
            "已交付": STAGE_DELIVERED,
            "DELIVERED": STAGE_DELIVERED,
        }.get(stage, stage if stage in ORDER_STAGES else STAGE_CONFIRMED)

        query_text = str(
            raw.get("query_text")
            or raw.get("query")
            or raw.get("sourcing_query_text")
            or raw.get("text")
            or "红玫瑰 婚礼 长花期"
        )
        colors = _as_str_tuple(
            raw.get("preferred_colors") or raw.get("colors") or raw.get("color")
        )
        query_vec = _as_float_tuple(raw.get("query_vec") or raw.get("vector") or ())
        min_vase = float(raw.get("min_vase_hours", raw.get("min_vase", 60.0)) or 60.0)

        return cls(
            order_id=order_id,
            florist_id=str(raw.get("florist_id") or raw.get("florist") or "FL-UNKNOWN"),
            dest_hub=dest_hub.upper(),
            query_text=query_text,
            preferred_colors=colors,
            requested_stems=int(requested or sum(line.stems for line in lines) or 0),
            min_vase_hours=min_vase,
            query_vec=query_vec,
            confirmed_ts=confirmed_ts,
            stage=stage,
            scheduled_ts=raw.get("scheduled_ts") or raw.get("production_ts"),
            outbound_ts=raw.get("outbound_ts") or raw.get("departure_ts") or raw.get("ship_ts"),
            outbound_actual_ts=(
                raw.get("outbound_actual_ts")
                or raw.get("shipped_ts")
                or raw.get("actual_outbound_ts")
            ),
            sourcing_query_id=raw.get("sourcing_query_id") or raw.get("query_id"),
            lines=lines,
            raw_payload=dict(raw),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "order_id": self.order_id,
            "florist_id": self.florist_id,
            "dest_hub": self.dest_hub,
            "query_text": self.query_text,
            "preferred_colors": list(self.preferred_colors),
            "requested_stems": self.requested_stems,
            "min_vase_hours": self.min_vase_hours,
            "query_vec": list(self.query_vec),
            "confirmed_ts": self.confirmed_ts,
            "stage": self.stage,
            "scheduled_ts": self.scheduled_ts,
            "outbound_ts": self.outbound_ts,
            "outbound_actual_ts": self.outbound_actual_ts,
            "sourcing_query_id": self.sourcing_query_id,
            "lines": [line.to_dict() for line in self.lines],
        }

    def lot_ids(self) -> list[str]:
        seen: set[str] = set()
        result: list[str] = []
        for line in self.lines:
            if line.lot_id not in seen:
                seen.add(line.lot_id)
                result.append(line.lot_id)
        return result


@dataclass(frozen=True)
class SamplingEmbargoNotice:
    """A post-hoc sampling-inspection embargo notice carrying a retrospective window."""

    notice_id: str
    embargo_version_id: str
    lot_id: str
    cultivar_code: str
    origin_hub: str
    effective_from: str
    effective_to: str
    from_epoch: float
    to_epoch: float
    inspected_ts: str
    issued_ts: str
    inspection_code: str = "POST_SAMPLING_DECAY"
    decay_grade: str = "POST_SAMPLING_FAILURE"
    measured_vase_hours: float = 36.0
    reason: str = ""
    published_to_m4: bool = False
    m4_status: str | None = None
    m4_fingerprint: str | None = None
    raw_payload: dict[str, Any] = field(default_factory=dict, compare=False)

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "SamplingEmbargoNotice":
        from ..core.coldchain_db import parse_iso_utc_epoch

        notice_id = str(
            raw.get("notice_id") or raw.get("id") or raw.get("event_id") or raw.get("sampling_id")
        )
        if not notice_id:
            raise OrderReopenError("Sampling embargo notice is missing notice_id")
        lot_id = str(raw.get("lot_id") or raw.get("batch_id") or raw.get("lot") or "")
        if not lot_id:
            raise OrderReopenError(f"Notice {notice_id} is missing lot_id")
        effective_from = str(
            raw.get("effective_from") or raw.get("window_from") or raw.get("from") or raw.get("start")
        )
        effective_to = str(
            raw.get("effective_to") or raw.get("window_to") or raw.get("to") or raw.get("end")
        )
        if not effective_from or not effective_to:
            raise OrderReopenError(f"Notice {notice_id} requires effective_from and effective_to")
        from_ep = parse_iso_utc_epoch(effective_from)
        to_ep = parse_iso_utc_epoch(effective_to)
        if from_ep >= to_ep:
            raise OrderReopenError(
                f"Notice {notice_id} window must satisfy from < to: "
                f"{effective_from} .. {effective_to}"
            )
        issued_ts = str(
            raw.get("issued_ts")
            or raw.get("detected_at")
            or raw.get("reported_at")
            or raw.get("published_at")
            or effective_from
        )
        inspected_ts = str(
            raw.get("inspected_ts")
            or raw.get("sampled_at")
            or raw.get("sample_ts")
            or raw.get("inspection_ts")
            or issued_ts
        )
        version_id = str(
            raw.get("embargo_version_id")
            or raw.get("version_id")
            or f"EMB-POSTSMP-{notice_id}"
        )
        reason = str(
            raw.get("embargo_reason")
            or raw.get("reason")
            or raw.get("summary")
            or f"事后抽检不合格，追溯禁售批次 {lot_id}"
        )
        return cls(
            notice_id=notice_id,
            embargo_version_id=version_id,
            lot_id=lot_id,
            cultivar_code=str(raw.get("cultivar_code") or ""),
            origin_hub=str(raw.get("origin_hub") or "").upper(),
            effective_from=effective_from,
            effective_to=effective_to,
            from_epoch=from_ep,
            to_epoch=to_ep,
            inspected_ts=inspected_ts,
            issued_ts=issued_ts,
            inspection_code=str(raw.get("inspection_code") or raw.get("code") or "POST_SAMPLING_DECAY"),
            decay_grade=str(raw.get("decay_grade") or raw.get("grade") or "POST_SAMPLING_FAILURE"),
            measured_vase_hours=float(raw.get("measured_vase_hours", 36.0) or 36.0),
            reason=reason,
            raw_payload=dict(raw),
        )

    def to_embargo_version_dict(self) -> dict[str, Any]:
        """Map the notice onto the M4 EmbargoBatchVersion publish contract."""
        return {
            "version_id": self.embargo_version_id,
            "lot_id": self.lot_id,
            "cultivar_code": self.cultivar_code or f"UNKNOWN-{self.lot_id}",
            "origin_hub": self.origin_hub or "UNK",
            "effective_from": self.effective_from,
            "effective_to": self.effective_to,
            "measured_vase_hours": self.measured_vase_hours,
            "decay_grade": self.decay_grade,
            "embargo_reason": f"[事后抽检] {self.reason}",
            "published_by": str(self.raw_payload.get("published_by", "qc-post-sampling")),
        }

    def fact_dict(self) -> dict[str, Any]:
        return {
            "notice_id": self.notice_id,
            "embargo_version_id": self.embargo_version_id,
            "lot_id": self.lot_id,
            "cultivar_code": self.cultivar_code,
            "origin_hub": self.origin_hub,
            "effective_from": self.effective_from,
            "effective_to": self.effective_to,
            "from_epoch": self.from_epoch,
            "to_epoch": self.to_epoch,
            "inspected_ts": self.inspected_ts,
            "issued_ts": self.issued_ts,
            "inspection_code": self.inspection_code,
            "decay_grade": self.decay_grade,
            "measured_vase_hours": self.measured_vase_hours,
            "reason": self.reason,
        }

    def to_dict(self) -> dict[str, Any]:
        data = self.fact_dict()
        data.update(
            {
                "published_to_m4": self.published_to_m4,
                "m4_status": self.m4_status,
                "m4_fingerprint": self.m4_fingerprint,
            }
        )
        return data


@dataclass(frozen=True)
class CoverageEvidence:
    """One auditable coverage match between an order line and a trace notice window."""

    order_id: str
    line_id: str
    lot_id: str
    notice_id: str
    embargo_version_id: str
    notice_window_start: str
    notice_window_end: str
    order_window_start: str
    order_window_end: str
    overlap_start: str | None
    overlap_end: str | None
    matched: bool
    match_detail: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "order_id": self.order_id,
            "line_id": self.line_id,
            "lot_id": self.lot_id,
            "notice_id": self.notice_id,
            "embargo_version_id": self.embargo_version_id,
            "notice_window": [self.notice_window_start, self.notice_window_end],
            "order_exposure_window": [self.order_window_start, self.order_window_end],
            "overlap_window": (
                [self.overlap_start, self.overlap_end]
                if self.overlap_start and self.overlap_end
                else None
            ),
            "matched": self.matched,
            "match_detail": self.match_detail,
        }


@dataclass(frozen=True)
class BoundaryDecision:
    """The reviewable reopen/keep boundary for one confirmed order under one scope."""

    decision_id: str
    run_id: str
    order_id: str
    scope_mode: str
    action: str
    reason_code: str
    reason_detail: str
    affected_lot_ids: tuple[str, ...]
    coverage_count: int
    evidences: tuple[CoverageEvidence, ...]
    wide_action: str
    narrow_action: str
    scope_differs: bool
    already_outbound: bool
    fact_digest: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "decision_id": self.decision_id,
            "run_id": self.run_id,
            "order_id": self.order_id,
            "scope_mode": self.scope_mode,
            "boundary_action": self.action,
            "action": self.action,
            "decision": self.action,
            "reason_code": self.reason_code,
            "reason_detail": self.reason_detail,
            "affected_lot_ids": list(self.affected_lot_ids),
            "coverage_count": self.coverage_count,
            "already_outbound": self.already_outbound,
            "wide_action": self.wide_action,
            "narrow_action": self.narrow_action,
            "scope_differs": self.scope_differs,
            "fact_digest": self.fact_digest,
            "evidence": [e.to_dict() for e in self.evidences],
        }


@dataclass(frozen=True)
class ScopeComparison:
    """Quantified wide-vs-narrow withdrawal boundary for reviewer sign-off."""

    requested_scope: str
    wide_reopen_order_ids: tuple[str, ...]
    narrow_reopen_order_ids: tuple[str, ...]
    requested_reopen_order_ids: tuple[str, ...]
    requested_keep_order_ids: tuple[str, ...]
    wide_only_reopen_order_ids: tuple[str, ...]
    counts: dict[str, int]

    def to_dict(self) -> dict[str, Any]:
        return {
            "requested_scope": self.requested_scope,
            "wide_scope_action": SCOPE_WIDE_BATCH_TRACE,
            "narrow_scope_action": SCOPE_PRE_OUTBOUND_GATE,
            "wide_reopen_order_ids": list(self.wide_reopen_order_ids),
            "narrow_reopen_order_ids": list(self.narrow_reopen_order_ids),
            "requested_reopen_order_ids": list(self.requested_reopen_order_ids),
            "requested_keep_order_ids": list(self.requested_keep_order_ids),
            "wide_only_reopen_order_ids": list(self.wide_only_reopen_order_ids),
            "review_note": (
                "WIDE blocks every affected batch from further outbound but reopens all "
                "same-batch scheduled orders; NARROW preserves pre-outbound delivery but "
                "retains already-outbound affected orders with trace evidence. The "
                "wide_only_reopen_order_ids are exactly the boundary disagreement set."
            ),
            "counts": dict(self.counts),
        }


@dataclass(frozen=True)
class BackfillOutcome:
    """Result of sourcing a reopened order's replacement from the current recall."""

    order_id: str
    fact_digest: str
    evaluation_id: str
    backfill_query_id: str
    status: str  # BACKFILLED | PENDING
    confirmed: bool
    candidate_count: int
    deliverable_count: int
    excluded_affected_lot_ids: tuple[str, ...]
    chosen_lot_id: str | None
    chosen_cultivar_code: str | None
    chosen_origin_hub: str | None
    chosen_final_score: float | None
    chosen_offer: dict[str, Any] | None
    candidates: tuple[dict[str, Any], ...]
    fingerprints: dict[str, str]
    cache_status: str | None
    ledger_run_id: str | None
    confirmation_id: str | None
    failure_reason_code: str | None
    failure_reason_detail: str | None
    stale: bool = False
    invalidated_reason: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "order_id": self.order_id,
            "fact_digest": self.fact_digest,
            "evaluation_id": self.evaluation_id,
            "backfill_query_id": self.backfill_query_id,
            "backfill_status": self.status,
            "status": self.status,
            "confirmed": self.confirmed,
            "is_confirmed": self.confirmed,
            "pending": not self.confirmed,
            "candidate_count": self.candidate_count,
            "deliverable_count": self.deliverable_count,
            "excluded_affected_lot_ids": list(self.excluded_affected_lot_ids),
            "chosen_lot_id": self.chosen_lot_id,
            "replacement_lot_id": self.chosen_lot_id,
            "chosen_cultivar_code": self.chosen_cultivar_code,
            "replacement_cultivar_code": self.chosen_cultivar_code,
            "chosen_origin_hub": self.chosen_origin_hub,
            "chosen_final_score": self.chosen_final_score,
            "chosen_offer": self.chosen_offer,
            "candidates": list(self.candidates),
            "fact_binding": dict(self.fingerprints),
            "fingerprints": dict(self.fingerprints),
            "cache_status": self.cache_status,
            "ledger_run_id": self.ledger_run_id,
            "confirmation_id": self.confirmation_id,
            "failure_reason_code": self.failure_reason_code,
            "failure_reason_detail": self.failure_reason_detail,
            "stale": self.stale,
            "invalidated_reason": self.invalidated_reason,
        }


@dataclass(frozen=True)
class ConfirmationRecord:
    """Idempotent backfill confirmation batch for one order under one fact digest."""

    confirmation_id: str
    order_id: str
    fact_digest: str
    evaluation_id: str
    ledger_run_id: str
    replacement_lot_id: str
    replacement_cultivar_code: str
    replacement_origin_hub: str
    replacement_stems: int
    final_score: float
    cache_status: str | None
    status: str
    created_at: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "confirmation_id": self.confirmation_id,
            "order_id": self.order_id,
            "fact_digest": self.fact_digest,
            "evaluation_id": self.evaluation_id,
            "ledger_run_id": self.ledger_run_id,
            "replacement_lot_id": self.replacement_lot_id,
            "replacement_cultivar_code": self.replacement_cultivar_code,
            "replacement_origin_hub": self.replacement_origin_hub,
            "replacement_stems": self.replacement_stems,
            "final_score": round(float(self.final_score), 8),
            "cache_status": self.cache_status,
            "status": self.status,
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class OrderLossRecord:
    """Order-level loss attribution: an affected original batch withdrawn from an order."""

    loss_id: str
    run_id: str
    order_id: str
    line_id: str
    original_lot_id: str
    cultivar_code: str
    origin_hub: str
    dest_hub: str
    stems: int
    loss_category: str
    reason_code: str
    reason_detail: str
    notice_id: str
    embargo_version_id: str | None
    overlap_start: str | None
    overlap_end: str | None
    fact_digest: str
    created_at: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "loss_id": self.loss_id,
            "run_id": self.run_id,
            "order_id": self.order_id,
            "line_id": self.line_id,
            "original_lot_id": self.original_lot_id,
            "lot_id": self.original_lot_id,
            "cultivar_code": self.cultivar_code,
            "origin_hub": self.origin_hub,
            "dest_hub": self.dest_hub,
            "stems": self.stems,
            "loss_category": self.loss_category,
            "drop_category": self.loss_category,
            "reason_code": self.reason_code,
            "reason_detail": self.reason_detail,
            "notice_id": self.notice_id,
            "embargo_version_id": self.embargo_version_id,
            "overlap_start": self.overlap_start,
            "overlap_end": self.overlap_end,
            "fact_digest": self.fact_digest,
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class OrderDispositionOutcome:
    """Aggregated per-order result of one disposition run."""

    order: ConfirmedOrder
    state: str
    decision: BoundaryDecision
    backfill: BackfillOutcome | None
    confirmation: ConfirmationRecord | None
    losses: tuple[OrderLossRecord, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "order_id": self.order.order_id,
            "florist_id": self.order.florist_id,
            "dest_hub": self.order.dest_hub,
            "order_stage": self.order.stage,
            "stage": self.order.stage,
            "disposition_state": self.state,
            "state": self.state,
            "status": self.state,
            "is_confirmed": self.state == STATE_REOPENED_CONFIRMED
            or (
                self.state == STATE_KEPT
                and self.decision.action == BOUNDARY_KEEP
                and self.decision.reason_code == REASON_NO_COVERAGE
            ),
            "pending": self.state == STATE_REOPENED_PENDING,
            "order": self.order.to_dict(),
            "boundary": self.decision.to_dict(),
            "decision": self.decision.to_dict(),
            "backfill": self.backfill.to_dict() if self.backfill else None,
            "confirmation": self.confirmation.to_dict() if self.confirmation else None,
            "loss_records": [loss.to_dict() for loss in self.losses],
        }


@dataclass(frozen=True)
class DispositionReport:
    """Full reviewable report for one post-hoc embargo disposition batch."""

    run_id: str
    fact_digest: str
    as_of_ts: str
    scope_mode: str
    boundary_rule_version: str
    fingerprints: dict[str, str]
    scope_comparison: ScopeComparison
    outcomes: tuple[OrderDispositionOutcome, ...]
    notice_publish_results: tuple[dict[str, Any], ...]
    invalidated_evaluation_ids: tuple[str, ...]
    counts: dict[str, int]
    generated_at: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "mode": "order_reopen_disposition",
            "run_id": self.run_id,
            "fact_digest": self.fact_digest,
            "as_of_ts": self.as_of_ts,
            "scope_mode": self.scope_mode,
            "boundary_rule_version": self.boundary_rule_version,
            "fingerprints": dict(self.fingerprints),
            "fact_binding": dict(self.fingerprints),
            "scope_comparison": self.scope_comparison.to_dict(),
            "notice_publish_results": list(self.notice_publish_results),
            "invalidated_evaluation_ids": list(self.invalidated_evaluation_ids),
            "counts": dict(self.counts),
            "generated_at": self.generated_at,
            "orders": [o.to_dict() for o in self.outcomes],
            "outcomes": [o.to_dict() for o in self.outcomes],
        }


@dataclass(frozen=True)
class OrderReopenExportReceipt:
    export_path: str
    run_count: int
    decision_count: int
    evaluation_count: int
    confirmation_count: int
    loss_count: int
    payload_sha256: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "export_path": self.export_path,
            "run_count": self.run_count,
            "decision_count": self.decision_count,
            "evaluation_count": self.evaluation_count,
            "confirmation_count": self.confirmation_count,
            "loss_count": self.loss_count,
            "payload_sha256": self.payload_sha256,
        }


__all__ = [
    "BOUNDARY_KEEP",
    "BOUNDARY_REOPEN",
    "BOUNDARY_RULE_VERSION",
    "CONFIRMATION_ACTIVE",
    "CONFIRMATION_SUPERSEDED",
    "BACKFILL_OK",
    "BACKFILL_PENDING",
    "EVAL_EMPTY",
    "EVAL_OK",
    "EVAL_STALE",
    "DEFAULT_SCOPE_MODE",
    "LOSS_CATEGORY_POST_HOC_SAMPLING_EMBARGO",
    "OUTBOUND_STAGES",
    "ORDER_STAGES",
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
    "BackfillOutcome",
    "BoundaryDecision",
    "ConfirmedOrder",
    "ConfirmedOrderLine",
    "ConfirmationRecord",
    "CoverageEvidence",
    "DispositionReport",
    "OrderDispositionOutcome",
    "OrderLossRecord",
    "OrderReopenError",
    "OrderReopenExportReceipt",
    "SamplingEmbargoNotice",
    "ScopeComparison",
    "normalize_scope_mode",
]
