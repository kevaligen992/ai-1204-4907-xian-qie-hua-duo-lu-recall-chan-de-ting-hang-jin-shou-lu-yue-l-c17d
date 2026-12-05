"""Current-fact recall backfill for reopened confirmed orders (M8).

Every reopened order is re-sourced through the live M1 -> M2 -> M6 pipeline at the
disposition as-of instant, i.e. against the *current* embargo / flight / quota /
policy facts.  No stored candidate list or previous backfill judgement is ever
reused as the source of a confirmation.  Two extra guards enforce the business
invariants:

1. Every lot covered by the triggering retrospective notice (the tainted batch set)
   is excluded from replacement selection even if a time-window edge would make
   M4's point lookup clear at the as-of instant — retrospective facts must not be
   mixed with current facts.
2. A backfill with no surviving current deliverable stays ``PENDING``; the caller
   must not create a confirmation.

Successful runs are additionally written to the M7 conservation ledger under a
deterministic ``LR-BF-<order>-<fact>`` run id so same-order/same-fact reruns upsert
the same ledger batch instead of duplicating runs.
"""

from __future__ import annotations

from dataclasses import dataclass
from dataclasses import replace as dc_replace
from typing import Any, Callable, Sequence

from ..floral_query_matcher.contracts import (
    FloralLotProfile,
    FloristOrderHistory,
    FloristSearchQuery,
)
from .boundary import deterministic_ids
from .contracts import (
    BACKFILL_OK,
    BACKFILL_PENDING,
    FAIL_EMPTY_RECALL_POOL,
    FAIL_NO_REPLACEMENT_OUTSIDE_AFFECTED,
    FAIL_ZERO_DELIVERABLE,
    ConfirmedOrder,
)


@dataclass(frozen=True)
class BackfillEvaluation:
    """Internal result of one current-recall backfill attempt (not yet persisted)."""

    order_id: str
    fact_digest: str
    query_id: str
    status: str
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
    ranked_dict: dict[str, Any]
    failure_reason_code: str | None
    failure_reason_detail: str | None


class CurrentBackfillRunner:
    """Runs the live sourcing pipeline for one reopened order."""

    def __init__(
        self,
        *,
        matcher: Any,
        ranker: Any,
        ledger: Any | None = None,
        catalog_provider: Callable[[], Sequence[FloralLotProfile]] | Sequence[FloralLotProfile] = (),
        order_history_provider: Callable[[], Sequence[FloristOrderHistory]] | Sequence[FloristOrderHistory] = (),
        record_ledger: bool = True,
    ) -> None:
        self._matcher = matcher
        self._ranker = ranker
        self._ledger = ledger
        self._catalog_provider = catalog_provider
        self._history_provider = order_history_provider
        self._default_record_ledger = record_ledger

    def _catalog(self) -> Sequence[FloralLotProfile]:
        if callable(self._catalog_provider):
            return self._catalog_provider()
        return self._catalog_provider

    def _history(self) -> Sequence[FloristOrderHistory]:
        if callable(self._history_provider):
            return self._history_provider()
        return self._history_provider

    def build_query(self, order: ConfirmedOrder, query_id: str, as_of_ts: str) -> FloristSearchQuery:
        """Build the CURRENT-fact sourcing query for the reopened order.

        The query timestamp is the disposition as-of (current facts), never the
        original order confirmation time, so point-in-time recall and gating see
        the live embargo/route/quota state.
        """
        return FloristSearchQuery(
            query_id=query_id,
            florist_id=order.florist_id,
            query_text=order.query_text,
            preferred_colors=order.preferred_colors,
            dest_hub=order.dest_hub,
            requested_stems=max(1, int(order.requested_stems or 1)),
            min_vase_hours=float(order.min_vase_hours),
            query_ts=as_of_ts,
            query_vec=order.query_vec,
            relevant_lot_ids=(),
        )

    def evaluate(
        self,
        order: ConfirmedOrder,
        *,
        fact_digest: str,
        as_of_ts: str,
        fingerprints: dict[str, str],
        affected_lot_ids: Sequence[str],
        record_ledger: bool | None = None,
    ) -> BackfillEvaluation:
        ids = deterministic_ids(order.order_id, fact_digest)
        query = self.build_query(order, ids["backfill_query_id"], as_of_ts)
        bundle = self._matcher.recall(query, list(self._catalog()), list(self._history()))
        ranked = self._ranker.rank_deliverable_bouquets(query, bundle)

        excluded = tuple(sorted(set(affected_lot_ids)))
        raw_offers = list(ranked.deliverable_offers)
        safe_offers = [offer for offer in raw_offers if offer.lot_id not in set(excluded)]

        fps = dict(fingerprints)
        fps.update(
            {
                "ranker_embargo_fingerprint": ranked.embargo_fingerprint,
                "ranker_route_fingerprint": ranked.route_fingerprint,
                "ranker_policy_fingerprint": ranked.policy_fingerprint,
                "cache_key": ranked.cache_key,
            }
        )

        common = dict(
            order_id=order.order_id,
            fact_digest=fact_digest,
            query_id=ids["backfill_query_id"],
            excluded_affected_lot_ids=excluded,
            fingerprints=fps,
            cache_status=ranked.cache_status,
            ranked_dict=ranked.to_dict(),
        )

        if ranked.recalled_count <= 0:
            return BackfillEvaluation(
                **common,
                status=BACKFILL_PENDING,
                confirmed=False,
                candidate_count=ranked.recalled_count,
                deliverable_count=0,
                chosen_lot_id=None,
                chosen_cultivar_code=None,
                chosen_origin_hub=None,
                chosen_final_score=None,
                chosen_offer=None,
                candidates=tuple(),
                ledger_run_id=None,
                failure_reason_code=FAIL_EMPTY_RECALL_POOL,
                failure_reason_detail=(
                    f"当前召回池为空（recalled={ranked.recalled_count}），"
                    "重开花单无候选可补位，保持待处理"
                ),
            )

        if not raw_offers:
            drop_breakdown: dict[str, int] = {}
            for drop in ranked.dropped_lots:
                drop_breakdown[drop.drop_category] = drop_breakdown.get(drop.drop_category, 0) + 1
            return BackfillEvaluation(
                **common,
                status=BACKFILL_PENDING,
                confirmed=False,
                candidate_count=ranked.recalled_count,
                deliverable_count=0,
                chosen_lot_id=None,
                chosen_cultivar_code=None,
                chosen_origin_hub=None,
                chosen_final_score=None,
                chosen_offer=None,
                candidates=tuple(o.to_dict() for o in raw_offers),
                ledger_run_id=None,
                failure_reason_code=FAIL_ZERO_DELIVERABLE,
                failure_reason_detail=(
                    "当前召回候选经禁售->停航->配额门控后可履约数为 0 "
                    f"(dropped_breakdown={drop_breakdown}, metrics="
                    f"{ranked.metrics.get('status_code')})，补位失败保持待处理"
                ),
            )

        if not safe_offers:
            return BackfillEvaluation(
                **common,
                status=BACKFILL_PENDING,
                confirmed=False,
                candidate_count=ranked.recalled_count,
                deliverable_count=len(raw_offers),
                chosen_lot_id=None,
                chosen_cultivar_code=None,
                chosen_origin_hub=None,
                chosen_final_score=None,
                chosen_offer=None,
                candidates=tuple(o.to_dict() for o in raw_offers),
                ledger_run_id=None,
                failure_reason_code=FAIL_NO_REPLACEMENT_OUTSIDE_AFFECTED,
                failure_reason_detail=(
                    f"当前可履约候选 {[o.lot_id for o in raw_offers]} 全部属于追溯受影响批次 "
                    f"{list(excluded)}；新旧事实不得混用，无安全补位，保持待处理"
                ),
            )

        chosen = safe_offers[0]
        ledger_run_id = ids["ledger_run_id"]
        should_record = (
            self._default_record_ledger if record_ledger is None else bool(record_ledger)
        )
        if should_record and self._ledger is not None:
            # Bind the M7 ledger batch to the deterministic order+fact key so a
            # same-order/same-fact rerun upserts the same run/details.
            ledger_result = dc_replace(ranked, run_id=ledger_run_id)
            self._ledger.record(ledger_result)

        return BackfillEvaluation(
            **common,
            status=BACKFILL_OK,
            confirmed=True,
            candidate_count=ranked.recalled_count,
            deliverable_count=len(raw_offers),
            chosen_lot_id=chosen.lot_id,
            chosen_cultivar_code=chosen.cultivar_code,
            chosen_origin_hub=chosen.origin_hub,
            chosen_final_score=float(chosen.final_score),
            chosen_offer=chosen.to_dict(),
            candidates=tuple(o.to_dict() for o in safe_offers),
            ledger_run_id=ledger_run_id,
            failure_reason_code=None,
            failure_reason_detail=None,
        )
