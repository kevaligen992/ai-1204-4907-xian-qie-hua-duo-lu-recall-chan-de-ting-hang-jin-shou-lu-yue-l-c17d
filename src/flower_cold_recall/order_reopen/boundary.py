"""Pure boundary engine for post-hoc sampling embargo trace coverage.

The engine is intentionally free of SQLite / recall dependencies so the reopen-vs-keep
boundary can be unit-tested and audited as a deterministic function of

    (confirmed order, sampling notice windows, as_of, scope policy).

Interval semantics reuse the project-wide half-open convention
``[effective_from, effective_to)`` (``start <= ts < end``) and the same overlap
helper as M3/M4, so adjacent windows never double-count.
"""

from __future__ import annotations

from typing import Iterable

from ..core.coldchain_db import compute_payload_digest, parse_iso_utc_epoch, to_iso_utc
from .contracts import (
    BOUNDARY_KEEP,
    BOUNDARY_REOPEN,
    BOUNDARY_RULE_VERSION,
    DEFAULT_SCOPE_MODE,
    OUTBOUND_STAGES,
    REASON_ALREADY_OUTBOUND_RETAIN,
    REASON_NO_COVERAGE,
    REASON_PRE_OUTBOUND_REOPEN,
    REASON_WIDE_SAME_BATCH_TRACE,
    SCOPE_PRE_OUTBOUND_GATE,
    SCOPE_WIDE_BATCH_TRACE,
    BoundaryDecision,
    ConfirmedOrder,
    CoverageEvidence,
    SamplingEmbargoNotice,
    ScopeComparison,
    normalize_scope_mode,
)


def half_open_overlap(
    start_a: float,
    end_a: float,
    start_b: float,
    end_b: float,
) -> tuple[float, float] | None:
    """Return overlapping half-open sub-interval ``[max(s), min(e))`` or None."""
    low = max(start_a, start_b)
    high = min(end_a, end_b)
    if low < high:
        return low, high
    return None


def order_exposure_interval(order: ConfirmedOrder, as_of_epoch: float) -> tuple[float, float, str]:
    """Return the order's batch-handling exposure window ``[start, end)``.

    The window starts at order confirmation (出单) and ends at the outbound time when
    known; for orders not yet outbound it ends at the disposition as-of instant,
    because the allocated batch is still inside the operating pipeline.  A distinct
    actual-outbound timestamp, when present, is honoured by the stage classifier.
    """
    start = parse_iso_utc_epoch(order.confirmed_ts)
    end_raw = order.outbound_actual_ts or order.outbound_ts
    if end_raw:
        end = parse_iso_utc_epoch(end_raw)
        if end <= start:
            # Defensive: malformed/zero-length interval falls back to as-of.
            end = max(as_of_epoch, start + 1.0)
    else:
        end = max(as_of_epoch, start + 1.0)
    return start, end, to_iso_utc(end)


def order_is_already_outbound(order: ConfirmedOrder, as_of_epoch: float) -> bool:
    """Stage-authoritative outbound check with a timestamp cross-check."""
    if order.stage in OUTBOUND_STAGES:
        return True
    actual = order.outbound_actual_ts
    if actual:
        try:
            return parse_iso_utc_epoch(actual) <= as_of_epoch
        except (ValueError, TypeError):
            return False
    return False


def build_coverage_evidence(
    order: ConfirmedOrder,
    notices: Iterable[SamplingEmbargoNotice],
    as_of_ts: str,
) -> tuple[CoverageEvidence, ...]:
    """Trace every order line against every notice window and emit auditable evidence."""
    as_of_ep = parse_iso_utc_epoch(as_of_ts)
    exp_start, exp_end, exp_end_iso = order_exposure_interval(order, as_of_ep)
    evidences: list[CoverageEvidence] = []
    for line in order.lines:
        for notice in notices:
            if notice.lot_id != line.lot_id:
                continue
            overlap = half_open_overlap(
                notice.from_epoch,
                notice.to_epoch,
                exp_start,
                exp_end,
            )
            if overlap is not None:
                ov_start = to_iso_utc(overlap[0])
                ov_end = to_iso_utc(overlap[1])
                detail = (
                    f"批次 {line.lot_id} 命中抽检禁售 {notice.notice_id} "
                    f"窗口 [{notice.effective_from}, {notice.effective_to}) 与花单 "
                    f"{order.order_id} 履约暴露窗 [{order.confirmed_ts}, {exp_end_iso}) "
                    f"半开重叠 [{ov_start}, {ov_end})"
                )
                matched = True
            else:
                ov_start = ov_end = None
                detail = (
                    f"批次 {line.lot_id} 虽匹配通知 {notice.notice_id}，但禁售窗口与花单"
                    f"暴露窗 [{order.confirmed_ts}, {exp_end_iso}) 无半开交集"
                )
                matched = False
            evidences.append(
                CoverageEvidence(
                    order_id=order.order_id,
                    line_id=line.line_id,
                    lot_id=line.lot_id,
                    notice_id=notice.notice_id,
                    embargo_version_id=notice.embargo_version_id,
                    notice_window_start=notice.effective_from,
                    notice_window_end=notice.effective_to,
                    order_window_start=order.confirmed_ts,
                    order_window_end=exp_end_iso,
                    overlap_start=ov_start,
                    overlap_end=ov_end,
                    matched=matched,
                    match_detail=detail,
                )
            )
    return tuple(evidences)


def classify_boundary(
    order: ConfirmedOrder,
    evidences: tuple[CoverageEvidence, ...],
    *,
    scope_mode: str,
    fact_digest: str,
    run_id: str,
    as_of_ts: str,
) -> BoundaryDecision:
    """Classify one order's reopen/keep boundary under both scopes; pick requested."""
    scope = normalize_scope_mode(scope_mode)
    as_of_ep = parse_iso_utc_epoch(as_of_ts)
    matched = [e for e in evidences if e.matched]
    affected_lots = tuple(sorted({e.lot_id for e in matched}))
    already_out = order_is_already_outbound(order, as_of_ep)

    if not matched:
        wide_action = BOUNDARY_KEEP
        narrow_action = BOUNDARY_KEEP
        reason_code = REASON_NO_COVERAGE
        reason_detail = (
            f"花单 {order.order_id} 的 {len(order.lines)} 个花批均未被当前事后抽检禁售"
            "追溯窗口覆盖，边界保留原确认交付，不触发重开补位"
        )
    else:
        overlap_desc = ", ".join(
            f"{e.notice_id}@{e.overlap_start}..{e.overlap_end}" for e in matched
        )
        # Wide scope: batch-level trace closure — every covered order reopens,
        # including already-outbound ones (physical recall / replacement trace).
        wide_action = BOUNDARY_REOPEN
        if already_out:
            narrow_action = BOUNDARY_KEEP
            reason_code = REASON_ALREADY_OUTBOUND_RETAIN
            reason_detail = (
                f"窄口径边界：花单 {order.order_id} 阶段={order.stage} 已出库/交付，"
                f"受影响批次 {list(affected_lots)} 命中追溯重叠（{overlap_desc}）；"
                "为保住在途交付保留该单并挂事后追溯与质量复核，宽口径下将重开追回"
            )
        else:
            narrow_action = BOUNDARY_REOPEN
            reason_code = REASON_PRE_OUTBOUND_REOPEN
            reason_detail = (
                f"窄口径边界：花单 {order.order_id} 阶段={order.stage} 尚未出库，"
                f"受影响批次 {list(affected_lots)} 命中追溯重叠（{overlap_desc}）；"
                "重开花单且仅允许以当前召回结果补位，阻断受影响花批继续出库"
            )
        # Wide reason overrides the requested decision text when wide is requested.
        wide_reason_detail = (
            f"宽口径边界：花单 {order.order_id} 含被追溯窗口覆盖的同批花批 "
            f"{list(affected_lots)}（{overlap_desc}）；按同批追溯一律重开，"
            "以最宽撤回范围阻断受影响花批继续出库（同批排产花单将整体重开）"
        )
        if scope == SCOPE_WIDE_BATCH_TRACE:
            reason_code = REASON_WIDE_SAME_BATCH_TRACE
            reason_detail = wide_reason_detail
        elif already_out:
            # narrow reason already set
            pass
        else:
            # narrow pre-outbound reason already set
            pass

    action = wide_action if scope == SCOPE_WIDE_BATCH_TRACE else narrow_action
    decision_id = f"BD-{order.order_id}-{fact_digest[:12]}"
    return BoundaryDecision(
        decision_id=decision_id,
        run_id=run_id,
        order_id=order.order_id,
        scope_mode=scope,
        action=action,
        reason_code=reason_code,
        reason_detail=reason_detail,
        affected_lot_ids=affected_lots,
        coverage_count=len(matched),
        evidences=evidences,
        wide_action=wide_action,
        narrow_action=narrow_action,
        scope_differs=(wide_action != narrow_action),
        already_outbound=already_out,
        fact_digest=fact_digest,
    )


def build_scope_comparison(
    decisions: Iterable[BoundaryDecision],
    requested_scope: str,
) -> ScopeComparison:
    """Aggregate wide vs narrow reopen sets so the boundary trade-off is reviewable."""
    scope = normalize_scope_mode(requested_scope)
    decisions = tuple(decisions)
    wide_ids = tuple(sorted(d.order_id for d in decisions if d.wide_action == BOUNDARY_REOPEN))
    narrow_ids = tuple(sorted(d.order_id for d in decisions if d.narrow_action == BOUNDARY_REOPEN))
    requested_reopen = tuple(
        sorted(d.order_id for d in decisions if d.action == BOUNDARY_REOPEN)
    )
    requested_keep = tuple(sorted(d.order_id for d in decisions if d.action == BOUNDARY_KEEP))
    wide_only = tuple(sorted(set(wide_ids) - set(narrow_ids)))
    return ScopeComparison(
        requested_scope=scope,
        wide_reopen_order_ids=wide_ids,
        narrow_reopen_order_ids=narrow_ids,
        requested_reopen_order_ids=requested_reopen,
        requested_keep_order_ids=requested_keep,
        wide_only_reopen_order_ids=wide_only,
        counts={
            "total_orders": len(decisions),
            "wide_reopen": len(wide_ids),
            "narrow_reopen": len(narrow_ids),
            "requested_reopen": len(requested_reopen),
            "requested_keep": len(requested_keep),
            "wide_only_differential": len(wide_only),
            "boundary_rule_version": BOUNDARY_RULE_VERSION,
        },
    )


def compute_fact_digest(
    *,
    as_of_ts: str,
    scope_mode: str,
    notices: Iterable[SamplingEmbargoNotice],
    orders: Iterable[ConfirmedOrder],
    fingerprints: dict[str, str],
    code_version: str,
    boundary_rule_version: str = BOUNDARY_RULE_VERSION,
) -> tuple[str, str]:
    """Return ``(fact_digest, run_id)`` binding every fact a backfill may use.

    The digest covers the boundary rule version, the as-of instant, the scope, the
    full notice set, the submitted orders (demand shape), and the upstream rule
    fingerprints (M4 embargo / M3 route / policy / quota).  Any embargo or flight
    rule update rotates a fingerprint and therefore invalidates old backfill keys.
    """
    scope = normalize_scope_mode(scope_mode)
    notice_list = sorted(notices, key=lambda n: n.notice_id)
    order_list = sorted(orders, key=lambda o: o.order_id)
    material = {
        "boundary_rule_version": boundary_rule_version,
        "code_version": code_version,
        "as_of_ts": to_iso_utc(parse_iso_utc_epoch(as_of_ts)),
        "scope_mode": scope,
        "notices": [n.fact_dict() for n in notice_list],
        "orders": [o.to_dict() for o in order_list],
        "fingerprints": dict(sorted(fingerprints.items())),
    }
    fact_digest = compute_payload_digest(material)[:16]
    orders_digest = compute_payload_digest(
        {"orders": [o.to_dict() for o in order_list]}
    )[:10]
    run_id = f"ODR-{fact_digest}-{orders_digest}"
    return fact_digest, run_id


def deterministic_ids(order_id: str, fact_digest: str) -> dict[str, str]:
    """Stable identity keys for the idempotent confirmation/evaluation batch."""
    short = fact_digest[:12]
    return {
        "evaluation_id": f"BFE-{order_id}-{short}",
        "confirmation_id": f"CONF-{order_id}-{short}",
        "ledger_run_id": f"LR-BF-{order_id}-{short}",
        "backfill_query_id": f"BFQ-{order_id}-{short}",
        "decision_id": f"BD-{order_id}-{short}",
    }


def loss_id_for(order_id: str, line_id: str, notice_id: str, fact_digest: str) -> str:
    return "OLR-" + compute_payload_digest(
        {
            "order_id": order_id,
            "line_id": line_id,
            "notice_id": notice_id,
            "fact_digest": fact_digest,
        }
    )[:16]


def fingerprint_change_reasons(old_fps: dict[str, str] | None, new_fps: dict[str, str]) -> list[str]:
    """Compare stored fact fingerprints with the current bundle; return exact reasons."""
    if not old_fps:
        return ["fact_bundle_rebuilt"]
    reasons: list[str] = []
    for key, value in sorted(new_fps.items()):
        if old_fps.get(key) != value:
            reasons.append(f"{key}_fingerprint_changed")
    for key in old_fps:
        if key not in new_fps:
            reasons.append(f"{key}_fingerprint_removed")
    return reasons or ["fact_digest_changed"]


# Entry-point aliases for the pure boundary helpers.
trace_embargo_coverage = build_coverage_evidence
compute_boundary_decision = classify_boundary
build_reopen_keep_comparison = build_scope_comparison
