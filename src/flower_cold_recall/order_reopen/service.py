"""Public service facade for M8 order_reopen: post-hoc sampling embargo disposition.

Wires the pure boundary engine, SQLite store, and the live M1/M2/M6 recall pipeline
(plus M7 conservation ledger) into one idempotent entry point used by the CLI, the
HTTP dispatch layer, and the compatibility alias packages.
"""

from __future__ import annotations

import time
from dataclasses import replace as dc_replace
from pathlib import Path
from typing import Any, Callable, Sequence

from ..bouquet_recall_ranker import BouquetRecallRankerService
from ..core.coldchain_db import (
    ColdChainDatabase,
    atomic_write_json,
    compute_payload_digest,
    load_policy_config,
    to_iso_utc,
)
from ..floral_drop_ledger import FloralDropLedgerService
from ..floral_query_matcher import FloralQueryMatcherService
from ..flight_route_gate import FlightRouteGateService
from ..hybrid_flower_fusion import HybridFlowerFusionService
from ..packing_quota_filter import PackingQuotaFilterService
from ..vase_life_embargo import VaseLifeEmbargoService
from .backfill import CurrentBackfillRunner
from .boundary import (
    build_scope_comparison,
    build_coverage_evidence,
    classify_boundary,
    compute_fact_digest,
    deterministic_ids,
    loss_id_for,
)
from .contracts import (
    BOUNDARY_REOPEN,
    CONFIRMATION_ACTIVE,
    DEFAULT_SCOPE_MODE,
    EVAL_OK,
    EVAL_EMPTY,
    LOSS_CATEGORY_POST_HOC_SAMPLING_EMBARGO,
    STATE_KEPT,
    STATE_REOPENED_CONFIRMED,
    STATE_REOPENED_PENDING,
    BackfillOutcome,
    ConfirmedOrder,
    ConfirmationRecord,
    DispositionReport,
    OrderDispositionOutcome,
    OrderLossRecord,
    OrderReopenError,
    OrderReopenExportReceipt,
    SamplingEmbargoNotice,
    normalize_scope_mode,
)
from .reopen_store import OrderReopenStore


def _now_iso() -> str:
    return to_iso_utc(time.time())


def _coerce_db(db: ColdChainDatabase | str | Path) -> ColdChainDatabase:
    if isinstance(db, ColdChainDatabase):
        return db
    return ColdChainDatabase(db)


class OrderReopenService:
    """Dispose post-hoc sampling embargoes against confirmed orders.

    The primary entry is :meth:`dispose` (also available as ``run`` / ``handle`` /
    ``process`` / ``trace``).  It is safe to call repeatedly with the same order
    set and the same upstream facts: deterministic IDs upsert the same batch and
    no duplicate confirmation or loss rows are produced.
    """

    def __init__(
        self,
        db: ColdChainDatabase | str | Path | None = None,
        *,
        runtime: Any | None = None,
        matcher: Any | None = None,
        ranker: Any | None = None,
        ledger: FloralDropLedgerService | None = None,
        embargo: VaseLifeEmbargoService | None = None,
        route_gate: FlightRouteGateService | None = None,
        quota: PackingQuotaFilterService | None = None,
        fusion: HybridFlowerFusionService | None = None,
        policy: dict[str, Any] | None = None,
        catalog_lots: Sequence[Any] | Callable[[], Sequence[Any]] = (),
        order_history: Sequence[Any] | Callable[[], Sequence[Any]] = (),
        record_ledger: bool = True,
        db_path: ColdChainDatabase | str | Path | None = None,
        embargo_service: VaseLifeEmbargoService | None = None,
        route_gate_service: FlightRouteGateService | None = None,
        ledger_service: FloralDropLedgerService | None = None,
        matcher_service: Any | None = None,
        ranker_service: Any | None = None,
        quota_service: PackingQuotaFilterService | None = None,
        fusion_service: HybridFlowerFusionService | None = None,
        policy_config: dict[str, Any] | None = None,
        **_extra: Any,
    ) -> None:
        # Accept the *_service / db_path keyword vocabulary used by sibling modules
        # and external test harnesses as aliases for the canonical parameters.
        db = db if db is not None else db_path
        matcher = matcher if matcher is not None else matcher_service
        ranker = ranker if ranker is not None else ranker_service
        ledger = ledger if ledger is not None else ledger_service
        embargo = embargo if embargo is not None else embargo_service
        route_gate = route_gate if route_gate is not None else route_gate_service
        quota = quota if quota is not None else quota_service
        fusion = fusion if fusion is not None else fusion_service
        policy = policy if policy is not None else policy_config

        if runtime is not None:
            self._db = runtime.db
            self._policy = runtime.policy
            self._matcher = runtime.matcher
            self._ranker = runtime.ranker
            self._ledger = runtime.ledger
            self._embargo = runtime.embargo
            self._route_gate = runtime.route_gate
            self._quota = runtime.quota
            self._catalog_provider = lambda: runtime.catalog_lots
            self._history_provider = lambda: runtime.order_history
        else:
            if db is None:
                raise OrderReopenError(
                    "OrderReopenService requires a ColdChainDatabase/path or a runtime"
                )
            self._db = _coerce_db(db)
            self._policy = dict(policy or load_policy_config())
            fulfillment_cfg = self._policy.get("fulfillment", {})
            self._matcher = matcher or FloralQueryMatcherService(self._policy.get("channels", {}))
            self._fusion = fusion or HybridFlowerFusionService(self._policy)
            self._embargo = embargo or VaseLifeEmbargoService(self._db)
            self._route_gate = route_gate or FlightRouteGateService(self._db)
            self._quota = quota or PackingQuotaFilterService(
                default_max_cartons=int(fulfillment_cfg.get("default_max_cartons_per_route", 18)),
                default_max_weight_kg=float(fulfillment_cfg.get("default_max_weight_kg_per_route", 240.0)),
            )
            self._ranker = ranker or BouquetRecallRankerService(
                fusion_service=self._fusion,
                route_gate_service=self._route_gate,
                embargo_service=self._embargo,
                quota_service=self._quota,
                policy=self._policy,
            )
            self._ledger = ledger or FloralDropLedgerService(self._db)
            self._catalog_provider = catalog_lots
            self._history_provider = order_history

        self._store = OrderReopenStore(self._db)
        self._record_ledger = record_ledger
        self._runner = CurrentBackfillRunner(
            matcher=self._matcher,
            ranker=self._ranker,
            ledger=self._ledger,
            catalog_provider=self._catalog_provider,
            order_history_provider=self._history_provider,
            record_ledger=record_ledger,
        )

    # ------------------------------------------------------------------ parsing
    @staticmethod
    def parse_orders(payload: dict[str, Any]) -> list[ConfirmedOrder]:
        raw_orders = (
            payload.get("orders")
            or payload.get("confirmed_orders")
            or payload.get("order_list")
            or ()
        )
        if isinstance(raw_orders, dict):
            raw_orders = [raw_orders]
        return [ConfirmedOrder.from_dict(item) for item in raw_orders]

    @staticmethod
    def parse_notices(payload: dict[str, Any]) -> list[SamplingEmbargoNotice]:
        raw_notices = (
            payload.get("notices")
            or payload.get("sampling_notices")
            or payload.get("post_hoc_embargoes")
            or payload.get("embargo_notices")
            or payload.get("sampling_embargo")
            or ()
        )
        if isinstance(raw_notices, dict):
            raw_notices = [raw_notices]
        return [SamplingEmbargoNotice.from_dict(item) for item in raw_notices]

    # ------------------------------------------------------------- fingerprints
    def current_fingerprints(self) -> dict[str, str]:
        embargo_fp = self._embargo.active_fingerprint()
        # Keep M3 bound schedule aligned with the latest M4 snapshot before fp read.
        self._route_gate.sync_embargo_fingerprint(embargo_fp)
        route_fp = self._route_gate.active_fingerprint()
        policy_fp = self._ranker._current_policy_fingerprint()
        quota_fp = self._ranker._current_quota_fingerprint()
        return {
            "embargo_fingerprint": embargo_fp,
            "route_fingerprint": route_fp,
            "policy_fingerprint": policy_fp,
            "quota_fingerprint": quota_fp,
        }

    def _notice_fingerprint(self, notices: Sequence[SamplingEmbargoNotice]) -> str:
        return compute_payload_digest(
            {"notices": [n.fact_dict() for n in sorted(notices, key=lambda n: n.notice_id)]}
        )[:20]

    def _code_version(self) -> str:
        return str(self._policy.get("code_version", "flower_cold_recall-1.0.0"))

    # -------------------------------------------------------------------- main
    def dispose(self, payload: dict[str, Any]) -> DispositionReport:
        """Run one idempotent post-hoc sampling embargo disposition batch."""
        if not isinstance(payload, dict):
            raise OrderReopenError("Disposition payload must be a JSON object")
        as_of_ts = str(payload.get("as_of_ts") or payload.get("as_of") or "")
        if not as_of_ts:
            raise OrderReopenError("Disposition payload requires as_of_ts")
        scope_mode = normalize_scope_mode(payload.get("scope_mode", payload.get("scope", DEFAULT_SCOPE_MODE)))
        record_ledger = bool(payload.get("record_ledger", self._record_ledger))

        orders = self.parse_orders(payload)
        notices = self.parse_notices(payload)
        if not orders:
            raise OrderReopenError("Disposition payload requires at least one confirmed order")

        # 1) Persist order master data (idempotent upsert by order_id).
        for order in sorted(orders, key=lambda o: o.order_id):
            self._store.upsert_order(order)

        # 2) Publish post-hoc notices into M4 so the live gating/fingerprint chain
        #    sees them.  An M4 overlap rejection does not void the inspection fact:
        #    the notice still drives the M8 boundary and is recorded with its status.
        publish_results: list[dict[str, Any]] = []
        published_notices: list[SamplingEmbargoNotice] = []
        for notice in sorted(notices, key=lambda n: n.notice_id):
            result_entry: dict[str, Any] = {
                "notice_id": notice.notice_id,
                "embargo_version_id": notice.embargo_version_id,
                "accepted": False,
                "status": None,
                "embargo_fingerprint": None,
                "conflicts": [],
            }
            try:
                pub = self._embargo.publish_from_dict(notice.to_embargo_version_dict())
                result_entry.update(
                    {
                        "accepted": bool(pub.accepted),
                        "status": pub.status,
                        "embargo_fingerprint": pub.embargo_fingerprint,
                        "fingerprint_changed": bool(pub.fingerprint_changed),
                        "conflicts": [c.to_dict() for c in pub.conflicts],
                    }
                )
                notice = dc_replace(
                    notice,
                    published_to_m4=bool(pub.accepted),
                    m4_status=pub.status,
                    m4_fingerprint=pub.embargo_fingerprint,
                )
            except Exception as exc:  # noqa: BLE001 - record and continue trace
                result_entry.update({"status": "PUBLISH_ERROR", "error": str(exc)})
                notice = dc_replace(notice, published_to_m4=False, m4_status="PUBLISH_ERROR")
            publish_results.append(result_entry)
            published_notices.append(notice)
            self._store.upsert_notice(notice)
            self._store.update_notice_publish_result(
                notice.notice_id,
                published=notice.published_to_m4,
                status=notice.m4_status,
                fingerprint=notice.m4_fingerprint,
            )

        # 3) Bind the complete current fact bundle.
        fingerprints = self.current_fingerprints()
        fingerprints["notice_fingerprint"] = self._notice_fingerprint(published_notices)

        fact_digest, run_id = compute_fact_digest(
            as_of_ts=as_of_ts,
            scope_mode=scope_mode,
            notices=published_notices,
            orders=orders,
            fingerprints=fingerprints,
            code_version=self._code_version(),
        )
        orders_digest = run_id.rsplit("-", 1)[-1]
        now = _now_iso()

        # 4) Boundary classification for every order under both scopes.
        decisions = []
        evidence_by_order: dict[str, tuple[Any, ...]] = {}
        for order in sorted(orders, key=lambda o: o.order_id):
            evidences = build_coverage_evidence(order, published_notices, as_of_ts)
            decision = classify_boundary(
                order,
                evidences,
                scope_mode=scope_mode,
                fact_digest=fact_digest,
                run_id=run_id,
                as_of_ts=as_of_ts,
            )
            self._store.upsert_decision(decision, now=now)
            decisions.append(decision)
            evidence_by_order[order.order_id] = evidences

        comparison = build_scope_comparison(decisions, scope_mode)

        # 5) Per-order stale-fact invalidation + reopen backfill + records.
        outcomes: list[OrderDispositionOutcome] = []
        invalidated_ids: list[str] = []
        for order in sorted(orders, key=lambda o: o.order_id):
            decision = next(d for d in decisions if d.order_id == order.order_id)

            # Any prior backfill judgement bound to an older fact bundle is void.
            stale_rows = self._store.stale_active_evaluations_for_order(
                order.order_id, fact_digest, fingerprints
            )
            invalidated_ids.extend(row["evaluation_id"] for row in stale_rows)

            if decision.action != BOUNDARY_REOPEN:
                self._store.update_order_state(
                    order.order_id,
                    STATE_KEPT,
                    fact_digest=fact_digest,
                    confirmation_id=None,
                    now=now,
                )
                outcomes.append(
                    OrderDispositionOutcome(
                        order=order,
                        state=STATE_KEPT,
                        decision=decision,
                        backfill=None,
                        confirmation=None,
                        losses=(),
                    )
                )
                continue

            # Order-level loss attribution for every matched covered line/notice.
            loss_records: list[OrderLossRecord] = []
            matched_evidence = [e for e in evidence_by_order[order.order_id] if e.matched]
            for ev in matched_evidence:
                line = next((ln for ln in order.lines if ln.line_id == ev.line_id), None)
                stems = int(line.stems if line is not None and line.stems else 0)
                loss = OrderLossRecord(
                    loss_id=loss_id_for(order.order_id, ev.line_id, ev.notice_id, fact_digest),
                    run_id=run_id,
                    order_id=order.order_id,
                    line_id=ev.line_id,
                    original_lot_id=ev.lot_id,
                    cultivar_code=next(
                        (ln.cultivar_code for ln in order.lines if ln.line_id == ev.line_id),
                        "",
                    ),
                    origin_hub=next(
                        (n.origin_hub for n in published_notices if n.notice_id == ev.notice_id),
                        "",
                    ),
                    dest_hub=order.dest_hub,
                    stems=stems,
                    loss_category=LOSS_CATEGORY_POST_HOC_SAMPLING_EMBARGO,
                    reason_code=decision.reason_code,
                    reason_detail=ev.match_detail,
                    notice_id=ev.notice_id,
                    embargo_version_id=ev.embargo_version_id,
                    overlap_start=ev.overlap_start,
                    overlap_end=ev.overlap_end,
                    fact_digest=fact_digest,
                    created_at=now,
                )
                self._store.upsert_loss_record(loss)
                loss_records.append(loss)

            # Current-recall-only backfill.
            evaluation = self._runner.evaluate(
                order,
                fact_digest=fact_digest,
                as_of_ts=as_of_ts,
                fingerprints=fingerprints,
                affected_lot_ids=decision.affected_lot_ids,
                record_ledger=record_ledger,
            )
            ids = deterministic_ids(order.order_id, fact_digest)
            eval_status = EVAL_OK if evaluation.confirmed else EVAL_EMPTY
            self._store.upsert_evaluation(
                {
                    "evaluation_id": ids["evaluation_id"],
                    "order_id": order.order_id,
                    "fact_digest": fact_digest,
                    "run_id": run_id,
                    "status": eval_status,
                    "backfill_query_id": evaluation.query_id,
                    "candidate_count": evaluation.candidate_count,
                    "deliverable_count": evaluation.deliverable_count,
                    "excluded_affected_lot_ids": evaluation.excluded_affected_lot_ids,
                    "chosen_lot_id": evaluation.chosen_lot_id,
                    "chosen_cultivar_code": evaluation.chosen_cultivar_code,
                    "chosen_origin_hub": evaluation.chosen_origin_hub,
                    "chosen_final_score": evaluation.chosen_final_score,
                    "candidates": list(evaluation.candidates),
                    "fingerprints": evaluation.fingerprints,
                    "cache_status": evaluation.cache_status,
                    "ledger_run_id": evaluation.ledger_run_id,
                    "failure_reason_code": evaluation.failure_reason_code,
                    "failure_reason_detail": evaluation.failure_reason_detail,
                    "invalidated_reason": None,
                },
                now=now,
            )

            backfill_outcome = BackfillOutcome(
                order_id=order.order_id,
                fact_digest=fact_digest,
                evaluation_id=ids["evaluation_id"],
                backfill_query_id=ids["backfill_query_id"],
                status=evaluation.status,
                confirmed=evaluation.confirmed,
                candidate_count=evaluation.candidate_count,
                deliverable_count=evaluation.deliverable_count,
                excluded_affected_lot_ids=evaluation.excluded_affected_lot_ids,
                chosen_lot_id=evaluation.chosen_lot_id,
                chosen_cultivar_code=evaluation.chosen_cultivar_code,
                chosen_origin_hub=evaluation.chosen_origin_hub,
                chosen_final_score=evaluation.chosen_final_score,
                chosen_offer=evaluation.chosen_offer,
                candidates=evaluation.candidates,
                fingerprints=fingerprints,
                cache_status=evaluation.cache_status,
                ledger_run_id=evaluation.ledger_run_id,
                confirmation_id=ids["confirmation_id"] if evaluation.confirmed else None,
                failure_reason_code=evaluation.failure_reason_code,
                failure_reason_detail=evaluation.failure_reason_detail,
            )

            confirmation: ConfirmationRecord | None = None
            if evaluation.confirmed and evaluation.chosen_lot_id is not None:
                confirmation = ConfirmationRecord(
                    confirmation_id=ids["confirmation_id"],
                    order_id=order.order_id,
                    fact_digest=fact_digest,
                    evaluation_id=ids["evaluation_id"],
                    ledger_run_id=ids["ledger_run_id"],
                    replacement_lot_id=evaluation.chosen_lot_id,
                    replacement_cultivar_code=evaluation.chosen_cultivar_code or "",
                    replacement_origin_hub=evaluation.chosen_origin_hub or "",
                    replacement_stems=order.requested_stems,
                    final_score=float(evaluation.chosen_final_score or 0.0),
                    cache_status=evaluation.cache_status,
                    status=CONFIRMATION_ACTIVE,
                    created_at=now,
                )
                self._store.upsert_confirmation(confirmation)
                self._store.update_order_state(
                    order.order_id,
                    STATE_REOPENED_CONFIRMED,
                    fact_digest=fact_digest,
                    confirmation_id=confirmation.confirmation_id,
                    now=now,
                )
            else:
                # Backfill failure: the order MUST remain pending, never confirmed.
                self._store.update_order_state(
                    order.order_id,
                    STATE_REOPENED_PENDING,
                    fact_digest=fact_digest,
                    confirmation_id=None,
                    now=now,
                )

            outcomes.append(
                OrderDispositionOutcome(
                    order=order,
                    state=(
                        STATE_REOPENED_CONFIRMED
                        if confirmation is not None
                        else STATE_REOPENED_PENDING
                    ),
                    decision=decision,
                    backfill=backfill_outcome,
                    confirmation=confirmation,
                    losses=tuple(loss_records),
                )
            )

        # 6) Run audit row + counts.
        reopen_outcomes = [o for o in outcomes if o.decision.action == BOUNDARY_REOPEN]
        pending_count = sum(1 for o in outcomes if o.state == STATE_REOPENED_PENDING)
        confirmed_count = sum(1 for o in outcomes if o.state == STATE_REOPENED_CONFIRMED)
        affected_count = sum(1 for d in decisions if d.coverage_count > 0)
        run_record = {
            "run_id": run_id,
            "fact_digest": fact_digest,
            "as_of_ts": to_iso_utc(parse_epoch_safe(as_of_ts)),
            "scope_mode": scope_mode,
            "boundary_rule_version": "ORDER-BOUNDARY-RULE-v1",
            "fingerprints": fingerprints,
            "orders_digest": orders_digest,
            "total_orders": len(orders),
            "affected_orders": affected_count,
            "reopen_orders": len(reopen_outcomes),
            "keep_orders": len(outcomes) - len(reopen_outcomes),
            "pending_orders": pending_count,
            "confirmed_orders": confirmed_count,
            "invalidated_count": len(invalidated_ids),
            "created_at": now,
        }
        self._store.upsert_run(run_record)

        counts = {
            "total_orders": len(orders),
            "affected_orders": affected_count,
            "reopen_orders": len(reopen_outcomes),
            "keep_orders": len(outcomes) - len(reopen_outcomes),
            "backfill_confirmed": confirmed_count,
            "backfill_pending": pending_count,
            "loss_records": sum(len(o.losses) for o in outcomes),
            "invalidated_evaluations": len(invalidated_ids),
            "notices_published": sum(1 for r in publish_results if r["accepted"]),
            "notices_total": len(publish_results),
        }
        return DispositionReport(
            run_id=run_id,
            fact_digest=fact_digest,
            as_of_ts=run_record["as_of_ts"],
            scope_mode=scope_mode,
            boundary_rule_version="ORDER-BOUNDARY-RULE-v1",
            fingerprints=fingerprints,
            scope_comparison=comparison,
            outcomes=tuple(outcomes),
            notice_publish_results=tuple(publish_results),
            invalidated_evaluation_ids=tuple(invalidated_ids),
            counts=counts,
            generated_at=now,
        )

    # Convenience aliases for the entry-point vocabulary used across the codebase
    # and external harnesses.
    run = dispose
    handle = dispose
    process = dispose
    trace = dispose
    run_disposition = dispose
    run_disposition_payload = dispose
    dispose_payload = dispose
    dispose_from_dict = dispose
    dispose_orders = dispose
    handle_sampling_embargo = dispose
    handle_post_hoc_embargo = dispose
    submit_disposition = dispose
    reopen_from_notices = dispose
    post_hoc_dispose = dispose
    dispose_sampling_notices = dispose

    # ------------------------------------------------------------- preview API
    def preview_boundary(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Compute wide/narrow boundary without writing rows or publishing notices."""
        as_of_ts = str(payload.get("as_of_ts") or payload.get("as_of") or "")
        if not as_of_ts:
            raise OrderReopenError("Preview payload requires as_of_ts")
        scope_mode = normalize_scope_mode(payload.get("scope_mode", payload.get("scope", DEFAULT_SCOPE_MODE)))
        orders = self.parse_orders(payload)
        notices = self.parse_notices(payload)
        preview_digest = "PREVIEW-" + compute_payload_digest(payload)[:12]
        decisions = []
        for order in sorted(orders, key=lambda o: o.order_id):
            evidences = build_coverage_evidence(order, notices, as_of_ts)
            decisions.append(
                classify_boundary(
                    order,
                    evidences,
                    scope_mode=scope_mode,
                    fact_digest=preview_digest,
                    run_id=f"PREVIEW-{preview_digest}",
                    as_of_ts=as_of_ts,
                )
            )
        comparison = build_scope_comparison(decisions, scope_mode)
        return {
            "mode": "order_reopen_boundary_preview",
            "as_of_ts": as_of_ts,
            "scope_mode": scope_mode,
            "scope_comparison": comparison.to_dict(),
            "decisions": [d.to_dict() for d in decisions],
        }

    def trace_coverage(
        self,
        orders: Sequence[ConfirmedOrder] | Sequence[dict[str, Any]] | None = None,
        notices: Sequence[SamplingEmbargoNotice] | Sequence[dict[str, Any]] | None = None,
        as_of_ts: str | None = None,
    ) -> list[dict[str, Any]]:
        """Return raw coverage evidence rows (read-only trace helper)."""
        if as_of_ts is None:
            raise OrderReopenError("trace_coverage requires as_of_ts")
        order_objs = [
            o if isinstance(o, ConfirmedOrder) else ConfirmedOrder.from_dict(o)
            for o in (orders or [])
        ]
        notice_objs = [
            n if isinstance(n, SamplingEmbargoNotice) else SamplingEmbargoNotice.from_dict(n)
            for n in (notices or [])
        ]
        rows = []
        for order in order_objs:
            for ev in build_coverage_evidence(order, notice_objs, as_of_ts):
                rows.append(ev.to_dict())
        return rows

    # ------------------------------------------------------- single-order entry
    def dispose_order(
        self,
        order_id: str,
        *,
        as_of_ts: str | None = None,
        scope_mode: str = DEFAULT_SCOPE_MODE,
        notices: Sequence[dict[str, Any] | SamplingEmbargoNotice] | None = None,
    ) -> DispositionReport:
        """Re-dispose one persisted order (plus persisted or supplied notices)."""
        row = self._store.get_order(order_id)
        if row is None:
            raise OrderReopenError(f"Persisted confirmed order not found: {order_id}")
        order_payload = json_loads(row.get("raw_payload"))
        if notices is None:
            notices_payload = [dict(r) for r in self._store.list_notices()]
        else:
            notices_payload = [
                n.to_dict() if isinstance(n, SamplingEmbargoNotice) else dict(n) for n in notices
            ]
        return self.dispose(
            {
                "as_of_ts": as_of_ts or _now_iso(),
                "scope_mode": scope_mode,
                "orders": [order_payload],
                "notices": notices_payload,
            }
        )

    reopen_order = dispose_order
    backfill_order = dispose_order

    # ------------------------------------------------------------------- reads
    def list_runs(self) -> list[dict[str, Any]]:
        return self._store.list_runs()

    def list_orders(self, order_id: str | None = None) -> list[dict[str, Any]]:
        return self._store.list_orders(order_id)

    def list_decisions(
        self,
        run_id: str | None = None,
        order_id: str | None = None,
    ) -> list[dict[str, Any]]:
        return self._store.list_decisions(run_id=run_id, order_id=order_id)

    def list_evaluations(
        self,
        order_id: str | None = None,
        *,
        active_only: bool = False,
    ) -> list[dict[str, Any]]:
        return self._store.list_evaluations(order_id, active_only=active_only)

    def list_confirmations(self, order_id: str | None = None) -> list[dict[str, Any]]:
        return self._store.list_confirmations(order_id)

    def list_loss_records(self, order_id: str | None = None) -> list[dict[str, Any]]:
        return self._store.list_loss_records(order_id)

    def ledger_summary(self) -> dict[str, Any]:
        return self._store.ledger_summary()

    def export_json(self, target_path: str | Path) -> OrderReopenExportReceipt:
        summary = self._store.ledger_summary()
        payload = {
            "order_reopen_ledger_summary": summary,
            "runs": self._store.list_runs(),
            "decisions": self._store.list_decisions(),
            "evaluations": self._store.list_evaluations(),
            "confirmations": self._store.list_confirmations(),
            "loss_records": self._store.list_loss_records(),
            "orders": self._store.list_orders(),
        }
        dest = atomic_write_json(target_path, payload)
        digest = compute_payload_digest(payload)
        return OrderReopenExportReceipt(
            export_path=str(dest),
            run_count=summary["run_count"],
            decision_count=summary["decision_count"],
            evaluation_count=summary["evaluation_count"],
            confirmation_count=summary["confirmation_count"],
            loss_count=summary["loss_record_count"],
            payload_sha256=digest,
        )

    # Read/export vocabulary aliases.
    get_summary = ledger_summary
    get_ledger_summary = ledger_summary
    export_ledger = export_json
    list_all = ledger_summary


def parse_epoch_safe(ts: str) -> float:
    from ..core.coldchain_db import parse_iso_utc_epoch

    return parse_iso_utc_epoch(ts)


def json_loads(raw: Any) -> dict[str, Any]:
    import json

    if isinstance(raw, dict):
        return raw
    return json.loads(str(raw))
