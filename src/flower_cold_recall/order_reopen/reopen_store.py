"""SQLite WAL persistence for M8 confirmed orders, notices, boundary decisions,
backfill evaluations, idempotent confirmations, and order-level loss records."""

from __future__ import annotations

import json
from typing import Any, Sequence

from ..core.coldchain_db import ColdChainDatabase
from .contracts import (
    CONFIRMATION_ACTIVE,
    CONFIRMATION_SUPERSEDED,
    EVAL_STALE,
    ConfirmedOrder,
    ConfirmationRecord,
    OrderLossRecord,
    SamplingEmbargoNotice,
)

_ORDER_REOPEN_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS confirmed_flower_orders (
    order_id TEXT PRIMARY KEY,
    florist_id TEXT NOT NULL,
    dest_hub TEXT NOT NULL,
    query_text TEXT NOT NULL,
    preferred_colors TEXT NOT NULL,
    requested_stems INTEGER NOT NULL,
    min_vase_hours REAL NOT NULL,
    query_vec TEXT NOT NULL,
    confirmed_ts TEXT NOT NULL,
    stage TEXT NOT NULL,
    scheduled_ts TEXT,
    outbound_ts TEXT,
    outbound_actual_ts TEXT,
    sourcing_query_id TEXT,
    disposition_state TEXT NOT NULL,
    current_fact_digest TEXT,
    current_confirmation_id TEXT,
    raw_payload TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS confirmed_order_lines (
    line_id TEXT PRIMARY KEY,
    order_id TEXT NOT NULL,
    line_seq INTEGER NOT NULL,
    lot_id TEXT NOT NULL,
    cultivar_code TEXT NOT NULL,
    stems INTEGER NOT NULL,
    allocated_ts TEXT,
    UNIQUE(order_id, line_id)
);

CREATE INDEX IF NOT EXISTS idx_order_lines_lot ON confirmed_order_lines (lot_id);
CREATE INDEX IF NOT EXISTS idx_order_lines_order ON confirmed_order_lines (order_id);

CREATE TABLE IF NOT EXISTS sampling_embargo_notices (
    notice_id TEXT PRIMARY KEY,
    embargo_version_id TEXT NOT NULL,
    lot_id TEXT NOT NULL,
    cultivar_code TEXT NOT NULL,
    origin_hub TEXT NOT NULL,
    effective_from TEXT NOT NULL,
    effective_to TEXT NOT NULL,
    from_epoch REAL NOT NULL,
    to_epoch REAL NOT NULL,
    inspected_ts TEXT NOT NULL,
    issued_ts TEXT NOT NULL,
    inspection_code TEXT NOT NULL,
    decay_grade TEXT NOT NULL,
    measured_vase_hours REAL NOT NULL,
    reason TEXT NOT NULL,
    published_to_m4 INTEGER NOT NULL DEFAULT 0,
    m4_status TEXT,
    m4_fingerprint TEXT,
    raw_payload TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_notices_lot_window
    ON sampling_embargo_notices (lot_id, from_epoch, to_epoch);

CREATE TABLE IF NOT EXISTS order_reopen_runs (
    run_id TEXT PRIMARY KEY,
    fact_digest TEXT NOT NULL,
    as_of_ts TEXT NOT NULL,
    scope_mode TEXT NOT NULL,
    boundary_rule_version TEXT NOT NULL,
    fingerprints_json TEXT NOT NULL,
    orders_digest TEXT NOT NULL,
    total_orders INTEGER NOT NULL,
    affected_orders INTEGER NOT NULL,
    reopen_orders INTEGER NOT NULL,
    keep_orders INTEGER NOT NULL,
    pending_orders INTEGER NOT NULL,
    confirmed_orders INTEGER NOT NULL,
    invalidated_count INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS order_boundary_decisions (
    decision_id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL,
    order_id TEXT NOT NULL,
    scope_mode TEXT NOT NULL,
    boundary_action TEXT NOT NULL,
    reason_code TEXT NOT NULL,
    reason_detail TEXT NOT NULL,
    affected_lot_ids_json TEXT NOT NULL,
    coverage_count INTEGER NOT NULL,
    wide_action TEXT NOT NULL,
    narrow_action TEXT NOT NULL,
    scope_differs INTEGER NOT NULL,
    already_outbound INTEGER NOT NULL,
    fact_digest TEXT NOT NULL,
    evidence_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    UNIQUE(order_id, fact_digest)
);

CREATE INDEX IF NOT EXISTS idx_decisions_run ON order_boundary_decisions (run_id);
CREATE INDEX IF NOT EXISTS idx_decisions_action ON order_boundary_decisions (boundary_action);

CREATE TABLE IF NOT EXISTS order_backfill_evaluations (
    evaluation_id TEXT PRIMARY KEY,
    order_id TEXT NOT NULL,
    fact_digest TEXT NOT NULL,
    run_id TEXT NOT NULL,
    status TEXT NOT NULL,
    backfill_query_id TEXT NOT NULL,
    candidate_count INTEGER NOT NULL,
    deliverable_count INTEGER NOT NULL,
    excluded_affected_json TEXT NOT NULL,
    chosen_lot_id TEXT,
    chosen_cultivar_code TEXT,
    chosen_origin_hub TEXT,
    chosen_final_score REAL,
    candidates_json TEXT NOT NULL,
    fingerprints_json TEXT NOT NULL,
    cache_status TEXT,
    ledger_run_id TEXT,
    failure_reason_code TEXT,
    failure_reason_detail TEXT,
    invalidated_reason TEXT,
    is_active INTEGER NOT NULL DEFAULT 1,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(order_id, fact_digest)
);

CREATE INDEX IF NOT EXISTS idx_eval_order_active
    ON order_backfill_evaluations (order_id, is_active);

CREATE TABLE IF NOT EXISTS order_backfill_confirmations (
    confirmation_id TEXT PRIMARY KEY,
    order_id TEXT NOT NULL,
    fact_digest TEXT NOT NULL,
    evaluation_id TEXT NOT NULL,
    ledger_run_id TEXT NOT NULL,
    replacement_lot_id TEXT NOT NULL,
    replacement_cultivar_code TEXT NOT NULL,
    replacement_origin_hub TEXT NOT NULL,
    replacement_stems INTEGER NOT NULL,
    final_score REAL NOT NULL,
    cache_status TEXT,
    status TEXT NOT NULL,
    created_at TEXT NOT NULL,
    UNIQUE(order_id, fact_digest)
);

CREATE INDEX IF NOT EXISTS idx_confirm_order ON order_backfill_confirmations (order_id);

CREATE TABLE IF NOT EXISTS order_loss_records (
    loss_id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL,
    order_id TEXT NOT NULL,
    line_id TEXT NOT NULL,
    original_lot_id TEXT NOT NULL,
    cultivar_code TEXT NOT NULL,
    origin_hub TEXT NOT NULL,
    dest_hub TEXT NOT NULL,
    stems INTEGER NOT NULL,
    loss_category TEXT NOT NULL,
    reason_code TEXT NOT NULL,
    reason_detail TEXT NOT NULL,
    notice_id TEXT NOT NULL,
    embargo_version_id TEXT,
    overlap_start TEXT,
    overlap_end TEXT,
    fact_digest TEXT NOT NULL,
    created_at TEXT NOT NULL,
    UNIQUE(order_id, line_id, notice_id, fact_digest)
);

CREATE INDEX IF NOT EXISTS idx_loss_order ON order_loss_records (order_id);
CREATE INDEX IF NOT EXISTS idx_loss_lot ON order_loss_records (original_lot_id);
"""


def _now_iso() -> str:
    from ..core.coldchain_db import to_iso_utc
    import time

    return to_iso_utc(time.time())


class OrderReopenStore:
    """Transactional SQLite persistence for the M8 disposition flow."""

    def __init__(self, db: ColdChainDatabase) -> None:
        self._db = db
        self._db.execute_script(_ORDER_REOPEN_SCHEMA_SQL)

    # ------------------------------------------------------------------ orders
    def upsert_order(self, order: ConfirmedOrder, *, now: str | None = None) -> None:
        ts = now or _now_iso()
        with self._db.transaction() as conn:
            conn.execute(
                """
                INSERT INTO confirmed_flower_orders (
                    order_id, florist_id, dest_hub, query_text, preferred_colors,
                    requested_stems, min_vase_hours, query_vec, confirmed_ts, stage,
                    scheduled_ts, outbound_ts, outbound_actual_ts, sourcing_query_id,
                    disposition_state, current_fact_digest, current_confirmation_id,
                    raw_payload, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                          'PENDING_DISPOSITION', NULL, NULL, ?, ?, ?)
                ON CONFLICT(order_id) DO UPDATE SET
                    florist_id=excluded.florist_id,
                    dest_hub=excluded.dest_hub,
                    query_text=excluded.query_text,
                    preferred_colors=excluded.preferred_colors,
                    requested_stems=excluded.requested_stems,
                    min_vase_hours=excluded.min_vase_hours,
                    query_vec=excluded.query_vec,
                    confirmed_ts=excluded.confirmed_ts,
                    stage=excluded.stage,
                    scheduled_ts=excluded.scheduled_ts,
                    outbound_ts=excluded.outbound_ts,
                    outbound_actual_ts=excluded.outbound_actual_ts,
                    sourcing_query_id=excluded.sourcing_query_id,
                    raw_payload=excluded.raw_payload,
                    updated_at=excluded.updated_at
                """,
                (
                    order.order_id,
                    order.florist_id,
                    order.dest_hub,
                    order.query_text,
                    json.dumps(list(order.preferred_colors), ensure_ascii=False),
                    order.requested_stems,
                    order.min_vase_hours,
                    json.dumps(list(order.query_vec)),
                    order.confirmed_ts,
                    order.stage,
                    order.scheduled_ts,
                    order.outbound_ts,
                    order.outbound_actual_ts,
                    order.sourcing_query_id,
                    json.dumps(order.raw_payload, ensure_ascii=False, sort_keys=True),
                    ts,
                    ts,
                ),
            )
            conn.execute("DELETE FROM confirmed_order_lines WHERE order_id = ?", (order.order_id,))
            for line in order.lines:
                conn.execute(
                    """
                    INSERT INTO confirmed_order_lines (
                        line_id, order_id, line_seq, lot_id, cultivar_code,
                        stems, allocated_ts
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(line_id) DO UPDATE SET
                        order_id=excluded.order_id,
                        line_seq=excluded.line_seq,
                        lot_id=excluded.lot_id,
                        cultivar_code=excluded.cultivar_code,
                        stems=excluded.stems,
                        allocated_ts=excluded.allocated_ts
                    """,
                    (
                        line.line_id,
                        order.order_id,
                        line.line_seq,
                        line.lot_id,
                        line.cultivar_code,
                        line.stems,
                        line.allocated_ts,
                    ),
                )

    def update_order_state(
        self,
        order_id: str,
        state: str,
        *,
        fact_digest: str | None = None,
        confirmation_id: str | None = None,
        now: str | None = None,
    ) -> None:
        ts = now or _now_iso()
        with self._db.transaction() as conn:
            conn.execute(
                """
                UPDATE confirmed_flower_orders
                SET disposition_state = ?,
                    current_fact_digest = COALESCE(?, current_fact_digest),
                    current_confirmation_id = ?,
                    updated_at = ?
                WHERE order_id = ?
                """,
                (state, fact_digest, confirmation_id, ts, order_id),
            )

    def list_orders(self, order_id: str | None = None) -> list[dict[str, Any]]:
        if order_id:
            rows = self._db.fetch_all(
                "SELECT * FROM confirmed_flower_orders WHERE order_id = ?", (order_id,)
            )
        else:
            rows = self._db.fetch_all(
                "SELECT * FROM confirmed_flower_orders ORDER BY order_id ASC"
            )
        for row in rows:
            row["preferred_colors_list"] = json.loads(row.get("preferred_colors") or "[]")
            row["query_vec_list"] = json.loads(row.get("query_vec") or "[]")
            row["lines"] = self._db.fetch_all(
                "SELECT * FROM confirmed_order_lines WHERE order_id = ? ORDER BY line_seq ASC, line_id ASC",
                (row["order_id"],),
            )
        return rows

    def get_order(self, order_id: str) -> dict[str, Any] | None:
        rows = self.list_orders(order_id)
        return rows[0] if rows else None

    # ------------------------------------------------------------------ notices
    def upsert_notice(self, notice: SamplingEmbargoNotice, *, now: str | None = None) -> None:
        with self._db.transaction() as conn:
            conn.execute(
                """
                INSERT INTO sampling_embargo_notices (
                    notice_id, embargo_version_id, lot_id, cultivar_code, origin_hub,
                    effective_from, effective_to, from_epoch, to_epoch,
                    inspected_ts, issued_ts, inspection_code, decay_grade,
                    measured_vase_hours, reason, published_to_m4, m4_status,
                    m4_fingerprint, raw_payload
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(notice_id) DO UPDATE SET
                    embargo_version_id=excluded.embargo_version_id,
                    lot_id=excluded.lot_id,
                    cultivar_code=excluded.cultivar_code,
                    origin_hub=excluded.origin_hub,
                    effective_from=excluded.effective_from,
                    effective_to=excluded.effective_to,
                    from_epoch=excluded.from_epoch,
                    to_epoch=excluded.to_epoch,
                    inspected_ts=excluded.inspected_ts,
                    issued_ts=excluded.issued_ts,
                    inspection_code=excluded.inspection_code,
                    decay_grade=excluded.decay_grade,
                    measured_vase_hours=excluded.measured_vase_hours,
                    reason=excluded.reason,
                    published_to_m4=excluded.published_to_m4,
                    m4_status=excluded.m4_status,
                    m4_fingerprint=excluded.m4_fingerprint,
                    raw_payload=excluded.raw_payload
                """,
                (
                    notice.notice_id,
                    notice.embargo_version_id,
                    notice.lot_id,
                    notice.cultivar_code,
                    notice.origin_hub,
                    notice.effective_from,
                    notice.effective_to,
                    notice.from_epoch,
                    notice.to_epoch,
                    notice.inspected_ts,
                    notice.issued_ts,
                    notice.inspection_code,
                    notice.decay_grade,
                    notice.measured_vase_hours,
                    notice.reason,
                    1 if notice.published_to_m4 else 0,
                    notice.m4_status,
                    notice.m4_fingerprint,
                    json.dumps(notice.raw_payload, ensure_ascii=False, sort_keys=True),
                ),
            )

    def update_notice_publish_result(
        self,
        notice_id: str,
        *,
        published: bool,
        status: str | None,
        fingerprint: str | None,
    ) -> None:
        with self._db.transaction() as conn:
            conn.execute(
                """
                UPDATE sampling_embargo_notices
                SET published_to_m4 = ?, m4_status = ?, m4_fingerprint = ?
                WHERE notice_id = ?
                """,
                (1 if published else 0, status, fingerprint, notice_id),
            )

    def list_notices(self) -> list[dict[str, Any]]:
        return self._db.fetch_all(
            "SELECT * FROM sampling_embargo_notices ORDER BY notice_id ASC"
        )

    # --------------------------------------------------------------------- runs
    def upsert_run(self, run: dict[str, Any]) -> None:
        with self._db.transaction() as conn:
            conn.execute(
                """
                INSERT INTO order_reopen_runs (
                    run_id, fact_digest, as_of_ts, scope_mode, boundary_rule_version,
                    fingerprints_json, orders_digest, total_orders, affected_orders,
                    reopen_orders, keep_orders, pending_orders, confirmed_orders,
                    invalidated_count, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(run_id) DO UPDATE SET
                    fact_digest=excluded.fact_digest,
                    as_of_ts=excluded.as_of_ts,
                    scope_mode=excluded.scope_mode,
                    boundary_rule_version=excluded.boundary_rule_version,
                    fingerprints_json=excluded.fingerprints_json,
                    orders_digest=excluded.orders_digest,
                    total_orders=excluded.total_orders,
                    affected_orders=excluded.affected_orders,
                    reopen_orders=excluded.reopen_orders,
                    keep_orders=excluded.keep_orders,
                    pending_orders=excluded.pending_orders,
                    confirmed_orders=excluded.confirmed_orders,
                    invalidated_count=excluded.invalidated_count
                """,
                (
                    run["run_id"],
                    run["fact_digest"],
                    run["as_of_ts"],
                    run["scope_mode"],
                    run["boundary_rule_version"],
                    json.dumps(run["fingerprints"], ensure_ascii=False, sort_keys=True),
                    run["orders_digest"],
                    run["total_orders"],
                    run["affected_orders"],
                    run["reopen_orders"],
                    run["keep_orders"],
                    run["pending_orders"],
                    run["confirmed_orders"],
                    run["invalidated_count"],
                    run["created_at"],
                ),
            )

    def list_runs(self) -> list[dict[str, Any]]:
        rows = self._db.fetch_all(
            "SELECT * FROM order_reopen_runs ORDER BY created_at ASC, run_id ASC"
        )
        for row in rows:
            row["fingerprints"] = json.loads(row.get("fingerprints_json") or "{}")
        return rows

    # ---------------------------------------------------------------- decisions
    def upsert_decision(self, decision: Any, *, now: str | None = None) -> None:
        ts = now or _now_iso()
        with self._db.transaction() as conn:
            conn.execute(
                """
                INSERT INTO order_boundary_decisions (
                    decision_id, run_id, order_id, scope_mode, boundary_action,
                    reason_code, reason_detail, affected_lot_ids_json, coverage_count,
                    wide_action, narrow_action, scope_differs, already_outbound,
                    fact_digest, evidence_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(decision_id) DO UPDATE SET
                    run_id=excluded.run_id,
                    scope_mode=excluded.scope_mode,
                    boundary_action=excluded.boundary_action,
                    reason_code=excluded.reason_code,
                    reason_detail=excluded.reason_detail,
                    affected_lot_ids_json=excluded.affected_lot_ids_json,
                    coverage_count=excluded.coverage_count,
                    wide_action=excluded.wide_action,
                    narrow_action=excluded.narrow_action,
                    scope_differs=excluded.scope_differs,
                    already_outbound=excluded.already_outbound,
                    fact_digest=excluded.fact_digest,
                    evidence_json=excluded.evidence_json
                """,
                (
                    decision.decision_id,
                    decision.run_id,
                    decision.order_id,
                    decision.scope_mode,
                    decision.action,
                    decision.reason_code,
                    decision.reason_detail,
                    json.dumps(list(decision.affected_lot_ids), ensure_ascii=False),
                    decision.coverage_count,
                    decision.wide_action,
                    decision.narrow_action,
                    1 if decision.scope_differs else 0,
                    1 if decision.already_outbound else 0,
                    decision.fact_digest,
                    json.dumps([e.to_dict() for e in decision.evidences], ensure_ascii=False),
                    ts,
                ),
            )

    def list_decisions(
        self,
        run_id: str | None = None,
        order_id: str | None = None,
    ) -> list[dict[str, Any]]:
        sql = "SELECT * FROM order_boundary_decisions WHERE 1=1"
        params: list[Any] = []
        if run_id:
            sql += " AND run_id = ?"
            params.append(run_id)
        if order_id:
            sql += " AND order_id = ?"
            params.append(order_id)
        sql += " ORDER BY order_id ASC, decision_id ASC"
        rows = self._db.fetch_all(sql, tuple(params))
        for row in rows:
            row["affected_lot_ids"] = json.loads(row.get("affected_lot_ids_json") or "[]")
            row["evidence"] = json.loads(row.get("evidence_json") or "[]")
            row["scope_differs"] = bool(row["scope_differs"])
            row["already_outbound"] = bool(row["already_outbound"])
        return rows

    # ------------------------------------------------------------- evaluations
    def upsert_evaluation(self, ev: dict[str, Any], *, now: str | None = None) -> None:
        ts = now or _now_iso()
        with self._db.transaction() as conn:
            conn.execute(
                """
                INSERT INTO order_backfill_evaluations (
                    evaluation_id, order_id, fact_digest, run_id, status,
                    backfill_query_id, candidate_count, deliverable_count,
                    excluded_affected_json, chosen_lot_id, chosen_cultivar_code,
                    chosen_origin_hub, chosen_final_score, candidates_json,
                    fingerprints_json, cache_status, ledger_run_id,
                    failure_reason_code, failure_reason_detail,
                    invalidated_reason, is_active, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?)
                ON CONFLICT(evaluation_id) DO UPDATE SET
                    run_id=excluded.run_id,
                    status=excluded.status,
                    candidate_count=excluded.candidate_count,
                    deliverable_count=excluded.deliverable_count,
                    excluded_affected_json=excluded.excluded_affected_json,
                    chosen_lot_id=excluded.chosen_lot_id,
                    chosen_cultivar_code=excluded.chosen_cultivar_code,
                    chosen_origin_hub=excluded.chosen_origin_hub,
                    chosen_final_score=excluded.chosen_final_score,
                    candidates_json=excluded.candidates_json,
                    fingerprints_json=excluded.fingerprints_json,
                    cache_status=excluded.cache_status,
                    ledger_run_id=excluded.ledger_run_id,
                    failure_reason_code=excluded.failure_reason_code,
                    failure_reason_detail=excluded.failure_reason_detail,
                    invalidated_reason=excluded.invalidated_reason,
                    is_active=1,
                    updated_at=excluded.updated_at
                """,
                (
                    ev["evaluation_id"],
                    ev["order_id"],
                    ev["fact_digest"],
                    ev["run_id"],
                    ev["status"],
                    ev["backfill_query_id"],
                    ev["candidate_count"],
                    ev["deliverable_count"],
                    json.dumps(list(ev.get("excluded_affected_lot_ids", ())), ensure_ascii=False),
                    ev.get("chosen_lot_id"),
                    ev.get("chosen_cultivar_code"),
                    ev.get("chosen_origin_hub"),
                    ev.get("chosen_final_score"),
                    json.dumps(list(ev.get("candidates", ())), ensure_ascii=False, sort_keys=True),
                    json.dumps(ev["fingerprints"], ensure_ascii=False, sort_keys=True),
                    ev.get("cache_status"),
                    ev.get("ledger_run_id"),
                    ev.get("failure_reason_code"),
                    ev.get("failure_reason_detail"),
                    ev.get("invalidated_reason"),
                    ts,
                    ts,
                ),
            )

    def list_evaluations(
        self,
        order_id: str | None = None,
        *,
        active_only: bool = False,
    ) -> list[dict[str, Any]]:
        sql = "SELECT * FROM order_backfill_evaluations WHERE 1=1"
        params: list[Any] = []
        if order_id:
            sql += " AND order_id = ?"
            params.append(order_id)
        if active_only:
            sql += " AND is_active = 1"
        sql += " ORDER BY order_id ASC, created_at ASC, evaluation_id ASC"
        rows = self._db.fetch_all(sql, tuple(params))
        for row in rows:
            row["excluded_affected_lot_ids"] = json.loads(
                row.get("excluded_affected_json") or "[]"
            )
            row["candidates"] = json.loads(row.get("candidates_json") or "[]")
            row["fingerprints"] = json.loads(row.get("fingerprints_json") or "{}")
            row["is_active"] = bool(row["is_active"])
        return rows

    def mark_evaluation_stale(
        self,
        evaluation_id: str,
        reason: str,
        *,
        now: str | None = None,
    ) -> None:
        ts = now or _now_iso()
        with self._db.transaction() as conn:
            conn.execute(
                """
                UPDATE order_backfill_evaluations
                SET status = ?, is_active = 0, invalidated_reason = ?, updated_at = ?
                WHERE evaluation_id = ?
                """,
                (EVAL_STALE, reason, ts, evaluation_id),
            )

    def stale_active_evaluations_for_order(
        self,
        order_id: str,
        current_fact_digest: str,
        new_fingerprints: dict[str, str],
    ) -> list[dict[str, Any]]:
        """Mark every active evaluation bound to an older fact digest as stale."""
        prior = self.list_evaluations(order_id, active_only=True)
        stale: list[dict[str, Any]] = []
        for ev in prior:
            if ev["fact_digest"] == current_fact_digest:
                continue
            old_fps = ev.get("fingerprints") or {}
            reasons = [
                f"{key}_changed"
                for key, value in new_fingerprints.items()
                if old_fps.get(key) != value
            ]
            reason = "fact_bundle_changed:" + (",".join(reasons) if reasons else "digest_mismatch")
            self.mark_evaluation_stale(ev["evaluation_id"], reason)
            self.supersede_confirmation(ev["order_id"], ev["fact_digest"])
            ev["invalidated_reason"] = reason
            stale.append(ev)
        return stale

    # ----------------------------------------------------------- confirmations
    def upsert_confirmation(self, conf: ConfirmationRecord) -> None:
        with self._db.transaction() as conn:
            conn.execute(
                """
                INSERT INTO order_backfill_confirmations (
                    confirmation_id, order_id, fact_digest, evaluation_id, ledger_run_id,
                    replacement_lot_id, replacement_cultivar_code, replacement_origin_hub,
                    replacement_stems, final_score, cache_status, status, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(confirmation_id) DO UPDATE SET
                    evaluation_id=excluded.evaluation_id,
                    ledger_run_id=excluded.ledger_run_id,
                    replacement_lot_id=excluded.replacement_lot_id,
                    replacement_cultivar_code=excluded.replacement_cultivar_code,
                    replacement_origin_hub=excluded.replacement_origin_hub,
                    replacement_stems=excluded.replacement_stems,
                    final_score=excluded.final_score,
                    cache_status=excluded.cache_status,
                    status=excluded.status
                """,
                (
                    conf.confirmation_id,
                    conf.order_id,
                    conf.fact_digest,
                    conf.evaluation_id,
                    conf.ledger_run_id,
                    conf.replacement_lot_id,
                    conf.replacement_cultivar_code,
                    conf.replacement_origin_hub,
                    conf.replacement_stems,
                    float(conf.final_score),
                    conf.cache_status,
                    conf.status,
                    conf.created_at,
                ),
            )

    def supersede_confirmation(self, order_id: str, fact_digest: str) -> None:
        with self._db.transaction() as conn:
            conn.execute(
                """
                UPDATE order_backfill_confirmations
                SET status = ?
                WHERE order_id = ? AND fact_digest = ? AND status = ?
                """,
                (CONFIRMATION_SUPERSEDED, order_id, fact_digest, CONFIRMATION_ACTIVE),
            )

    def list_confirmations(self, order_id: str | None = None) -> list[dict[str, Any]]:
        if order_id:
            return self._db.fetch_all(
                "SELECT * FROM order_backfill_confirmations WHERE order_id = ? ORDER BY created_at ASC",
                (order_id,),
            )
        return self._db.fetch_all(
            "SELECT * FROM order_backfill_confirmations ORDER BY created_at ASC, confirmation_id ASC"
        )

    # ------------------------------------------------------------- loss records
    def upsert_loss_record(self, loss: OrderLossRecord) -> None:
        with self._db.transaction() as conn:
            conn.execute(
                """
                INSERT INTO order_loss_records (
                    loss_id, run_id, order_id, line_id, original_lot_id,
                    cultivar_code, origin_hub, dest_hub, stems, loss_category,
                    reason_code, reason_detail, notice_id, embargo_version_id,
                    overlap_start, overlap_end, fact_digest, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(loss_id) DO UPDATE SET
                    run_id=excluded.run_id,
                    reason_detail=excluded.reason_detail,
                    overlap_start=excluded.overlap_start,
                    overlap_end=excluded.overlap_end
                """,
                (
                    loss.loss_id,
                    loss.run_id,
                    loss.order_id,
                    loss.line_id,
                    loss.original_lot_id,
                    loss.cultivar_code,
                    loss.origin_hub,
                    loss.dest_hub,
                    loss.stems,
                    loss.loss_category,
                    loss.reason_code,
                    loss.reason_detail,
                    loss.notice_id,
                    loss.embargo_version_id,
                    loss.overlap_start,
                    loss.overlap_end,
                    loss.fact_digest,
                    loss.created_at,
                ),
            )

    def list_loss_records(self, order_id: str | None = None) -> list[dict[str, Any]]:
        if order_id:
            return self._db.fetch_all(
                "SELECT * FROM order_loss_records WHERE order_id = ? "
                "ORDER BY created_at ASC, loss_id ASC",
                (order_id,),
            )
        return self._db.fetch_all(
            "SELECT * FROM order_loss_records ORDER BY created_at ASC, loss_id ASC"
        )

    # ------------------------------------------------------------------ summary
    def ledger_summary(self) -> dict[str, Any]:
        orders = self.list_orders()
        decisions = self.list_decisions()
        evaluations = self.list_evaluations()
        confirmations = self.list_confirmations()
        losses = self.list_loss_records()
        runs = self.list_runs()

        state_counts: dict[str, int] = {}
        for o in orders:
            state_counts[o["disposition_state"]] = state_counts.get(o["disposition_state"], 0) + 1
        action_counts: dict[str, int] = {}
        for d in decisions:
            action_counts[d["boundary_action"]] = action_counts.get(d["boundary_action"], 0) + 1
        eval_counts: dict[str, int] = {}
        for e in evaluations:
            eval_counts[e["status"]] = eval_counts.get(e["status"], 0) + 1
        conf_active = [c for c in confirmations if c["status"] == CONFIRMATION_ACTIVE]
        loss_stems = sum(int(l["stems"]) for l in losses)
        return {
            "run_count": len(runs),
            "order_count": len(orders),
            "decision_count": len(decisions),
            "evaluation_count": len(evaluations),
            "confirmation_count": len(confirmations),
            "active_confirmation_count": len(conf_active),
            "loss_record_count": len(losses),
            "loss_stem_total": loss_stems,
            "orders_by_state": dict(sorted(state_counts.items())),
            "decisions_by_action": dict(sorted(action_counts.items())),
            "evaluations_by_status": dict(sorted(eval_counts.items())),
            "loss_by_category": _count_by(losses, "loss_category"),
            "loss_by_original_lot": _count_stems_by(losses, "original_lot_id"),
            "pending_order_ids": sorted(
                o["order_id"] for o in orders if o["disposition_state"] == "REOPENED_PENDING"
            ),
            "confirmed_order_ids": sorted(
                c["order_id"] for c in conf_active
            ),
            "runs": runs,
        }


def _count_by(rows: Sequence[dict[str, Any]], key: str) -> dict[str, int]:
    out: dict[str, int] = {}
    for row in rows:
        value = str(row.get(key) or "UNKNOWN")
        out[value] = out.get(value, 0) + 1
    return dict(sorted(out.items()))


def _count_stems_by(rows: Sequence[dict[str, Any]], key: str) -> dict[str, int]:
    out: dict[str, int] = {}
    for row in rows:
        value = str(row.get(key) or "UNKNOWN")
        out[value] = out.get(value, 0) + int(row.get("stems") or 0)
    return dict(sorted(out.items()))
