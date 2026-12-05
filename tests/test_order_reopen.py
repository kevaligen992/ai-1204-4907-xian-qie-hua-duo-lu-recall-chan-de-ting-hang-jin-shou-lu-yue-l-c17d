"""M8 tests: post-hoc sampling embargo trace, reviewable reopen/keep boundary,
current-recall backfill, fact-fingerprint invalidation, and idempotent ledger batches."""

from __future__ import annotations

import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path

from flower_cold_recall.api import FloralRecallRuntime, dispatch
from flower_cold_recall.cli import main as cli_main
from flower_cold_recall.flight_route_gate.contracts import FlightSuspensionRule
from flower_cold_recall.order_reopen import (
    BOUNDARY_REOPEN,
    STATE_REOPENED_CONFIRMED,
    STATE_REOPENED_PENDING,
    OrderReopenError,
    OrderReopenService,
)
from flower_cold_recall.order_reopen.boundary import (
    build_coverage_evidence,
    classify_boundary,
    normalize_scope_mode,
)
from flower_cold_recall.order_reopen.contracts import (
    ConfirmedOrder,
    SamplingEmbargoNotice,
)
from flower_cold_recall.vase_life_embargo import EmbargoBatchVersion

REPO_ROOT = Path(__file__).resolve().parents[1]
SCENARIO_PATH = REPO_ROOT / "sample_data" / "order_reopen_scenario.json"
AS_OF = "2026-12-05T03:00:00Z"

NARROW_REOPEN = {
    "ORD-BJ-20261204-203",
    "ORD-KMG-20261204-207",
    "ORD-SH-20261204-201",
    "ORD-SH-20261204-205",
    "ORD-SZ-20261204-204",
}
NARROW_KEEP = {"ORD-DLU-20261204-206", "ORD-SH-20261204-202"}


def load_scenario() -> dict:
    with SCENARIO_PATH.open("r", encoding="utf-8") as fh:
        return json.load(fh)


class OrderReopenBoundaryTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="fcr_m8_")
        self.db_path = Path(self._tmp.name) / "m8.sqlite3"
        self.runtime = FloralRecallRuntime(db_path=self.db_path, bootstrap_samples=True)
        self.scenario = load_scenario()

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_narrow_boundary_matches_reviewable_reopen_keep_partition(self) -> None:
        report = self.runtime.order_reopen.dispose(self.scenario)
        comp = report.scope_comparison.to_dict()

        self.assertEqual(report.scope_mode, "PRE_OUTBOUND_GATE")
        self.assertEqual(set(comp["narrow_reopen_order_ids"]), NARROW_REOPEN)
        self.assertEqual(set(comp["requested_keep_order_ids"]), NARROW_KEEP)
        # The already-outbound affected order is the exact wide/narrow disagreement.
        self.assertEqual(comp["wide_only_reopen_order_ids"], ["ORD-SH-20261204-202"])
        self.assertEqual(set(comp["wide_reopen_order_ids"]), NARROW_REOPEN | {
            "ORD-SH-20261204-202"
        })

        by_id = {o.order.order_id: o for o in report.outcomes}

        shipped = by_id["ORD-SH-20261204-202"]
        self.assertEqual(shipped.decision.action, "KEEP")
        self.assertEqual(shipped.decision.reason_code, "ALREADY_OUTBOUND_RETAIN_TRACE")
        self.assertTrue(shipped.decision.already_outbound)
        self.assertTrue(shipped.decision.scope_differs)
        self.assertEqual(shipped.decision.wide_action, BOUNDARY_REOPEN)
        self.assertIsNone(shipped.backfill)  # kept orders are not reopened/backfilled

        unaffected = by_id["ORD-DLU-20261204-206"]
        self.assertEqual(unaffected.decision.action, "KEEP")
        self.assertEqual(unaffected.decision.reason_code, "NO_EMBARGO_COVERAGE")
        self.assertEqual(unaffected.decision.evidences, ())

        # Every reopened decision carries auditable half-open overlap evidence.
        for order_id in NARROW_REOPEN:
            outcome = by_id[order_id]
            self.assertEqual(outcome.decision.action, BOUNDARY_REOPEN)
            matched = [e for e in outcome.decision.evidences if e.matched]
            self.assertGreaterEqual(len(matched), 1)
            for ev in matched:
                self.assertIsNotNone(ev.overlap_start)
                self.assertIsNotNone(ev.overlap_end)
                self.assertTrue(ev.overlap_start <= ev.overlap_end)
                self.assertTrue(ev.notice_id and ev.embargo_version_id)

        # All three post-hoc notices publish to M4 (the adjacent V03 window is allowed).
        pub_status = {r["notice_id"]: r for r in report.notice_publish_results}
        for notice_id in ("NTC-SMP-20261205-001", "NTC-SMP-20261205-002", "NTC-SMP-20261205-003"):
            self.assertTrue(pub_status[notice_id]["accepted"], pub_status[notice_id])

    def test_wide_scope_reopens_already_outbound_order_and_backfills(self) -> None:
        wide = dict(self.scenario, scope_mode="WIDE")
        report = self.runtime.order_reopen.dispose(wide)
        by_id = {o.order.order_id: o for o in report.outcomes}
        shipped = by_id["ORD-SH-20261204-202"]
        self.assertEqual(shipped.decision.action, BOUNDARY_REOPEN)
        self.assertEqual(shipped.state, STATE_REOPENED_CONFIRMED)
        self.assertTrue(shipped.backfill.confirmed)
        self.assertNotIn("LOT-YXI-261204-09", shipped.backfill.chosen_lot_id)
        self.assertIsNotNone(shipped.confirmation)
        # The shipped order's original tainted line is attributed as a loss.
        self.assertTrue(any(l.original_lot_id == "LOT-YXI-261204-09" for l in shipped.losses))
        self.assertEqual(report.counts["reopen_orders"], 6)
        self.assertEqual(report.counts["keep_orders"], 1)

    def test_preview_boundary_is_non_persistent_and_matches_disposition(self) -> None:
        preview = self.runtime.order_reopen.preview_boundary(self.scenario)
        self.assertEqual(preview["mode"], "order_reopen_boundary_preview")
        self.assertEqual(
            set(preview["scope_comparison"]["narrow_reopen_order_ids"]), NARROW_REOPEN
        )
        # Preview must not write any M8 rows.
        self.assertEqual(self.runtime.order_reopen.ledger_summary()["decision_count"], 0)

    def test_half_open_window_boundary_adjacent_and_touch_semantics(self) -> None:
        order = ConfirmedOrder.from_dict(
            {
                "order_id": "ORD-EDGE-1",
                "dest_hub": "SHA",
                "confirmed_ts": "2026-12-04T10:00:00Z",
                "outbound_ts": "2026-12-04T12:00:00Z",
                "stage": "SCHEDULED",
                "lines": [{"line_id": "L1", "lot_id": "LOT-EDGE", "stems": 100}],
            }
        )
        adjacent = SamplingEmbargoNotice.from_dict(
            {
                "notice_id": "N-ADJ",
                "lot_id": "LOT-EDGE",
                "effective_from": "2026-12-04T12:00:00Z",
                "effective_to": "2026-12-04T14:00:00Z",
            }
        )
        evs = build_coverage_evidence(order, [adjacent], "2026-12-05T03:00:00Z")
        self.assertTrue(evs and not evs[0].matched)
        decision = classify_boundary(
            order, evs, scope_mode="NARROW", fact_digest="f" * 16,
            run_id="RUN", as_of_ts="2026-12-05T03:00:00Z",
        )
        self.assertEqual(decision.action, "KEEP")
        self.assertEqual(decision.reason_code, "NO_EMBARGO_COVERAGE")

        touching = SamplingEmbargoNotice.from_dict(
            {
                "notice_id": "N-TOUCH",
                "lot_id": "LOT-EDGE",
                "effective_from": "2026-12-04T08:00:00Z",
                "effective_to": "2026-12-04T12:00:00Z",
            }
        )
        evs2 = build_coverage_evidence(order, [touching], "2026-12-05T03:00:00Z")
        self.assertTrue(evs2[0].matched)
        self.assertEqual(evs2[0].overlap_start, "2026-12-04T10:00:00Z")
        self.assertEqual(evs2[0].overlap_end, "2026-12-04T12:00:00Z")

        self.assertEqual(normalize_scope_mode("wide"), "WIDE_BATCH_TRACE")
        self.assertEqual(normalize_scope_mode("NARROW"), "PRE_OUTBOUND_GATE")
        with self.assertRaises(OrderReopenError):
            normalize_scope_mode("ULTRA")


class IdempotencyTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="fcr_m8_idem_")
        self.db_path = Path(self._tmp.name) / "idem.sqlite3"
        self.runtime = FloralRecallRuntime(db_path=self.db_path, bootstrap_samples=True)
        self.scenario = load_scenario()

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _table_count(self, table: str) -> int:
        row = self.runtime.db.fetch_one(f"SELECT COUNT(*) AS c FROM {table}")
        return int(row["c"])

    def _id_set(self, table: str, column: str) -> list[str]:
        rows = self.runtime.db.fetch_all(f"SELECT {column} AS k FROM {table} ORDER BY {column}")
        return [str(r["k"]) for r in rows]

    def test_same_order_same_fact_rerun_keeps_same_batch_no_duplicates(self) -> None:
        r1 = self.runtime.order_reopen.dispose(self.scenario)
        counts_after_first = {
            t: self._table_count(t)
            for t in (
                "confirmed_flower_orders",
                "confirmed_order_lines",
                "sampling_embargo_notices",
                "order_reopen_runs",
                "order_boundary_decisions",
                "order_backfill_evaluations",
                "order_backfill_confirmations",
                "order_loss_records",
                "floral_recall_runs",
                "floral_drop_details",
            )
        }
        conf_ids_1 = self._id_set("order_backfill_confirmations", "confirmation_id")
        loss_ids_1 = self._id_set("order_loss_records", "loss_id")
        eval_ids_1 = self._id_set("order_backfill_evaluations", "evaluation_id")
        decision_ids_1 = self._id_set("order_boundary_decisions", "decision_id")
        m7_run_ids_1 = self._id_set("floral_recall_runs", "run_id")
        fact_1, run_1 = r1.fact_digest, r1.run_id

        # Second identical rerun in the same process/runtime (ranker cache HIT path).
        r2 = self.runtime.order_reopen.dispose(self.scenario)
        self.assertEqual(r2.fact_digest, fact_1)
        self.assertEqual(r2.run_id, run_1)
        counts_after_second = {t: self._table_count(t) for t in counts_after_first}
        self.assertEqual(counts_after_second, counts_after_first)
        self.assertEqual(self._id_set("order_backfill_confirmations", "confirmation_id"), conf_ids_1)
        self.assertEqual(self._id_set("order_loss_records", "loss_id"), loss_ids_1)
        self.assertEqual(self._id_set("order_backfill_evaluations", "evaluation_id"), eval_ids_1)
        self.assertEqual(self._id_set("order_boundary_decisions", "decision_id"), decision_ids_1)
        self.assertEqual(self._id_set("floral_recall_runs", "run_id"), m7_run_ids_1)

        # Third rerun in a brand-new runtime on the same SQLite file (cold caches).
        runtime2 = FloralRecallRuntime(db_path=self.db_path, bootstrap_samples=True)
        r3 = runtime2.order_reopen.dispose(self.scenario)
        self.assertEqual(r3.fact_digest, fact_1)
        self.assertEqual(r3.run_id, run_1)
        self.assertEqual(self._table_count("order_backfill_confirmations"), len(conf_ids_1))
        self.assertEqual(self._table_count("order_loss_records"), len(loss_ids_1))
        self.assertEqual(self._table_count("order_backfill_evaluations"), len(eval_ids_1))
        self.assertEqual(self._table_count("order_boundary_decisions"), len(decision_ids_1))
        self.assertEqual(self._id_set("order_backfill_confirmations", "confirmation_id"), conf_ids_1)
        self.assertEqual(self._id_set("order_loss_records", "loss_id"), loss_ids_1)
        self.assertEqual(self._id_set("floral_recall_runs", "run_id"), m7_run_ids_1)

        # The deterministic M7 backfill runs remain conservation-exact.
        for run_id in m7_run_ids_1:
            record = self.runtime.ledger.list_runs(run_id=run_id)[0]
            self.assertTrue(record.conservation_verified)
            self.assertEqual(
                record.recalled_count,
                record.deliverable_count
                + record.dropped_vase_embargo
                + record.dropped_flight_suspended
                + record.dropped_packing_quota,
            )

    def test_http_rerun_returns_same_run_batch(self) -> None:
        st1, body1 = dispatch("POST", "/api/order-reopen/dispose", self.scenario, runtime=self.runtime)
        self.assertEqual(st1, 200)
        st2, body2 = dispatch(
            "POST", "/api/orders/reopen", self.scenario, runtime=self.runtime
        )
        self.assertEqual(st2, 200)
        self.assertEqual(body1["run_id"], body2["run_id"])
        self.assertEqual(body1["fact_digest"], body2["fact_digest"])
        summary = dispatch("GET", "/api/order-reopen/ledger", runtime=self.runtime)[1]
        self.assertEqual(summary["run_count"], 1)
        self.assertEqual(summary["confirmation_count"], 4)
        self.assertEqual(summary["loss_record_count"], 5)


class BackfillBehaviorTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="fcr_m8_bf_")
        self.db_path = Path(self._tmp.name) / "bf.sqlite3"
        self.runtime = FloralRecallRuntime(db_path=self.db_path, bootstrap_samples=True)
        self.scenario = load_scenario()

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_successful_backfill_is_current_recall_and_bound_to_deterministic_ledger(self) -> None:
        report = self.runtime.order_reopen.dispose(self.scenario)
        by_id = {o.order.order_id: o for o in report.outcomes}
        o201 = by_id["ORD-SH-20261204-201"]
        self.assertEqual(o201.state, STATE_REOPENED_CONFIRMED)
        bf = o201.backfill
        self.assertTrue(bf.confirmed)
        self.assertEqual(bf.status, "BACKFILLED")
        # Replacement comes from the live pipeline and is never a tainted lot.
        self.assertNotIn(bf.chosen_lot_id, o201.decision.affected_lot_ids)
        self.assertEqual(
            bf.ledger_run_id,
            f"LR-BF-ORD-SH-20261204-201-{report.fact_digest[:12]}",
        )
        ledger_runs = {r.run_id: r for r in self.runtime.ledger.list_runs()}
        self.assertIn(bf.ledger_run_id, ledger_runs)
        self.assertTrue(ledger_runs[bf.ledger_run_id].conservation_verified)
        # Fact binding carries the current upstream fingerprints.
        self.assertEqual(bf.fingerprints["embargo_fingerprint"], report.fingerprints["embargo_fingerprint"])
        self.assertEqual(bf.fingerprints["route_fingerprint"], report.fingerprints["route_fingerprint"])

    def test_backfill_failure_keeps_order_pending_and_never_confirmed(self) -> None:
        report = self.runtime.order_reopen.dispose(self.scenario)
        by_id = {o.order.order_id: o for o in report.outcomes}
        failed = by_id["ORD-SH-20261204-205"]
        self.assertEqual(failed.state, STATE_REOPENED_PENDING)
        self.assertFalse(failed.backfill.confirmed)
        self.assertEqual(failed.backfill.status, "PENDING")
        self.assertIsNone(failed.confirmation)
        self.assertIsNone(failed.backfill.chosen_lot_id)
        self.assertEqual(failed.backfill.failure_reason_code, "ZERO_DELIVERABLE_AFTER_GATES")

        summary = self.runtime.order_reopen.ledger_summary()
        self.assertIn("ORD-SH-20261204-205", summary["pending_order_ids"])
        self.assertNotIn("ORD-SH-20261204-205", summary["confirmed_order_ids"])
        confirmations = self.runtime.order_reopen.list_confirmations(order_id="ORD-SH-20261204-205")
        self.assertEqual(confirmations, [])
        order_row = self.runtime.order_reopen.list_orders(order_id="ORD-SH-20261204-205")[0]
        self.assertEqual(order_row["disposition_state"], "REOPENED_PENDING")
        self.assertIsNone(order_row["current_confirmation_id"])

        # HTTP view must also report pending rather than confirmed.
        st, body = dispatch(
            "GET",
            "/api/order-reopen/orders?order_id=ORD-SH-20261204-205",
            runtime=self.runtime,
        )
        self.assertEqual(st, 200)
        self.assertEqual(body["orders"][0]["disposition_state"], "REOPENED_PENDING")

    def test_past_retrospective_window_still_excludes_tainted_lot_from_backfill(self) -> None:
        # Restrict the current catalog to the single tainted lot; its notice window
        # has already ended at as_of, so M4 point-gating would clear it, but the M8
        # affected-batch exclusion must still refuse to reuse it as replacement.
        tainted = next(
            lot for lot in self.runtime.catalog_lots if lot.lot_id == "LOT-DLU-261204-10"
        )
        self.runtime.catalog_lots = [tainted]
        self.runtime.order_history = []
        payload = {
            "as_of_ts": AS_OF,
            "scope_mode": "NARROW",
            "notices": [
                {
                    "notice_id": "NTC-PAST-01",
                    "embargo_version_id": "EMB-POSTSMP-PAST-01",
                    "lot_id": "LOT-DLU-261204-10",
                    "cultivar_code": "CARN-PINK-A",
                    "origin_hub": "DLU",
                    "effective_from": "2026-12-03T00:00:00Z",
                    "effective_to": "2026-12-04T00:00:00Z",
                    "decay_grade": "POST_SAMPLING_FAILURE",
                    "embargo_reason": "历史追溯窗已结束但抽检事实仍封禁该批补位",
                }
            ],
            "orders": [
                {
                    "order_id": "ORD-PAST-01",
                    "florist_id": "FL-DLU-006",
                    "dest_hub": "SHA",
                    "query_text": "粉康乃馨 探望 长花期",
                    "preferred_colors": ["粉红"],
                    "requested_stems": 200,
                    "min_vase_hours": 48.0,
                    "query_vec": list(tainted.semantic_vec),
                    "confirmed_ts": "2026-12-03T10:00:00Z",
                    "stage": "SCHEDULED",
                    "outbound_ts": "2026-12-05T08:00:00Z",
                    "lines": [
                        {"line_id": "OL-PAST-1", "lot_id": "LOT-DLU-261204-10", "stems": 200}
                    ],
                }
            ],
        }
        report = self.runtime.order_reopen.dispose(payload)
        outcome = report.outcomes[0]
        self.assertEqual(outcome.decision.action, BOUNDARY_REOPEN)
        self.assertEqual(outcome.state, STATE_REOPENED_PENDING)
        self.assertEqual(
            outcome.backfill.failure_reason_code,
            "NO_REPLACEMENT_OUTSIDE_AFFECTED_BATCHES",
        )
        self.assertFalse(outcome.backfill.confirmed)
        self.assertEqual(self.runtime.order_reopen.list_confirmations(order_id="ORD-PAST-01"), [])


class FactInvalidationTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="fcr_m8_stale_")
        self.db_path = Path(self._tmp.name) / "stale.sqlite3"
        self.runtime = FloralRecallRuntime(db_path=self.db_path, bootstrap_samples=True)
        self.scenario = load_scenario()

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_embargo_rule_update_invalidates_old_backfill_and_never_mixes_facts(self) -> None:
        r1 = self.runtime.order_reopen.dispose(self.scenario)
        o201_old = next(o for o in r1.outcomes if o.order.order_id == "ORD-SH-20261204-201")
        old_eval_id = o201_old.backfill.evaluation_id
        old_conf_id = o201_old.confirmation.confirmation_id
        old_chosen = o201_old.backfill.chosen_lot_id
        old_fact = r1.fact_digest
        old_origin = o201_old.backfill.chosen_offer["origin_hub"]
        old_cultivar = o201_old.backfill.chosen_offer["cultivar_code"]

        # Rule update: newly embargo the previously chosen replacement lot across as-of.
        pub = self.runtime.embargo.publish(
            EmbargoBatchVersion(
                version_id="EMB-TEST-INV-EMBARGO-01",
                lot_id=old_chosen,
                cultivar_code=old_cultivar or "ROSE",
                origin_hub=old_origin or "KMG",
                effective_from="2026-12-05T00:00:00Z",
                effective_to="2026-12-05T12:00:00Z",
                measured_vase_hours=31.0,
                decay_grade="POST_RULE_UPDATE",
                embargo_reason="禁售规则更新：旧补位候选批次被新抽检禁售覆盖",
                published_by="qc-test",
            )
        )
        self.assertTrue(pub.accepted, pub.to_dict())
        self.assertTrue(pub.fingerprint_changed)

        r2 = self.runtime.order_reopen.dispose(self.scenario)
        self.assertNotEqual(r2.fact_digest, old_fact)
        self.assertIn(old_eval_id, r2.invalidated_evaluation_ids)

        old_eval_rows = [
            e for e in self.runtime.order_reopen.list_evaluations(order_id="ORD-SH-20261204-201")
            if e["evaluation_id"] == old_eval_id
        ]
        self.assertEqual(len(old_eval_rows), 1)
        self.assertEqual(old_eval_rows[0]["status"], "STALE_INVALIDATED")
        self.assertFalse(old_eval_rows[0]["is_active"])
        self.assertIn("embargo_fingerprint_changed", old_eval_rows[0]["invalidated_reason"])

        old_conf_rows = [
            c for c in self.runtime.order_reopen.list_confirmations(order_id="ORD-SH-20261204-201")
            if c["confirmation_id"] == old_conf_id
        ]
        self.assertEqual(old_conf_rows[0]["status"], "SUPERSEDED_STALE")

        o201_new = next(o for o in r2.outcomes if o.order.order_id == "ORD-SH-20261204-201")
        self.assertEqual(o201_new.state, STATE_REOPENED_CONFIRMED)
        self.assertNotEqual(o201_new.confirmation.confirmation_id, old_conf_id)
        self.assertEqual(o201_new.confirmation.fact_digest, r2.fact_digest)
        new_chosen = o201_new.backfill.chosen_lot_id
        self.assertNotEqual(new_chosen, old_chosen)

        # The new confirmation is bound only to current facts: its lot is clear and
        # its route is deliverable at the disposition instant.
        emb_decision = self.runtime.embargo.evaluate_lot(new_chosen, AS_OF)
        self.assertFalse(emb_decision.embargoed, emb_decision.reason)
        route_decision = self.runtime.route_gate.evaluate_route(
            o201_new.order.dest_hub and o201_new.backfill.chosen_offer["origin_hub"],
            o201_new.order.dest_hub,
            AS_OF,
        )
        self.assertTrue(route_decision.deliverable, route_decision.reason_detail)

    def test_flight_rule_update_invalidates_old_backfill(self) -> None:
        r1 = self.runtime.order_reopen.dispose(self.scenario)
        o204_old = next(o for o in r1.outcomes if o.order.order_id == "ORD-SZ-20261204-204")
        old_eval_id = o204_old.backfill.evaluation_id
        old_chosen = o204_old.backfill.chosen_lot_id
        old_origin = o204_old.backfill.chosen_offer["origin_hub"]
        dest = o204_old.order.dest_hub  # SZX

        rule = FlightSuspensionRule(
            rule_id="FLT-TEST-INV-SZX-01",
            origin_hub=old_origin,
            dest_hub=dest,
            action="SUSPEND",
            priority=200,
            effective_from="2026-12-05T00:00:00Z",
            effective_to="2026-12-05T12:00:00Z",
            reason_code="TEST_POST_RULE_SUSPEND",
            reason_detail="停航规则更新使旧补位航线不可履约",
            max_cartons_override=0,
        )
        self.runtime.route_gate.upsert_rule(rule)
        gate = self.runtime.route_gate.evaluate_route(old_origin, dest, AS_OF)
        self.assertFalse(gate.deliverable)

        r2 = self.runtime.order_reopen.dispose(self.scenario)
        self.assertIn(old_eval_id, r2.invalidated_evaluation_ids)
        old_row = next(
            e for e in self.runtime.order_reopen.list_evaluations(order_id="ORD-SZ-20261204-204")
            if e["evaluation_id"] == old_eval_id
        )
        self.assertEqual(old_row["status"], "STALE_INVALIDATED")
        self.assertIn("route_fingerprint_changed", old_row["invalidated_reason"])

        o204_new = next(o for o in r2.outcomes if o.order.order_id == "ORD-SZ-20261204-204")
        self.assertEqual(o204_new.state, STATE_REOPENED_CONFIRMED)
        self.assertNotEqual(o204_new.backfill.chosen_lot_id, old_chosen)
        new_origin = o204_new.backfill.chosen_offer["origin_hub"]
        self.assertTrue(
            self.runtime.route_gate.evaluate_route(new_origin, dest, AS_OF).deliverable
        )


class EntryPointAndAliasTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="fcr_m8_entry_")
        self.db_path = Path(self._tmp.name) / "entry.sqlite3"
        self.runtime = FloralRecallRuntime(db_path=self.db_path, bootstrap_samples=True)
        self.scenario = load_scenario()

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_http_routes_catalog_dispatch_and_export(self) -> None:
        paths = {item["path"] for item in dispatch("GET", "/routes", runtime=self.runtime)[1]["routes"]}
        for path in (
            "/api/order-reopen/dispose",
            "/api/order-reopen/preview",
            "/api/order-reopen/runs",
            "/api/order-reopen/orders",
            "/api/order-reopen/decisions",
            "/api/order-reopen/backfills",
            "/api/order-reopen/confirmations",
            "/api/order-reopen/losses",
            "/api/order-reopen/ledger",
            "/api/order-reopen/export",
            "/api/orders/reopen",
            "/api/post-hoc-embargo/dispose",
            "/api/sampling-embargo/dispose",
        ):
            self.assertIn(path, paths, path)

        st, body = dispatch("POST", "/api/order-reopen/dispose", self.scenario, runtime=self.runtime)
        self.assertEqual(st, 200)
        self.assertEqual(body["counts"]["reopen_orders"], 5)
        self.assertEqual(body["counts"]["backfill_pending"], 1)

        st, runs = dispatch("GET", "/api/order-reopen/runs", runtime=self.runtime)
        self.assertEqual(st, 200)
        self.assertEqual(len(runs["runs"]), 1)
        st, decs = dispatch(
            "GET", "/api/order-reopen/decisions?scope=ignored", runtime=self.runtime
        )
        self.assertEqual(st, 200)
        self.assertEqual(len(decs["decisions"]), 7)
        st, losses = dispatch("GET", "/api/order-reopen/losses", runtime=self.runtime)
        self.assertEqual(len(losses["loss_records"]), 5)

        export_path = Path(self._tmp.name) / "m8_export.json"
        st, receipt = dispatch(
            "POST",
            "/api/order-reopen/export",
            {"export_path": str(export_path)},
            runtime=self.runtime,
        )
        self.assertEqual(st, 200)
        self.assertEqual(receipt["loss_count"], 5)
        self.assertTrue(export_path.is_file())
        exported = json.loads(export_path.read_text(encoding="utf-8"))
        self.assertIn("order_reopen_ledger_summary", exported)

        # Malformed scope is a 400, not a 500.
        st, bad = dispatch(
            "POST", "/api/order-reopen/dispose", dict(self.scenario, scope_mode="NOPE"),
            runtime=self.runtime,
        )
        self.assertEqual(st, 400)
        self.assertEqual(bad["error"], "INVALID_REQUEST")

    def test_cli_reopen_command_and_alias_rerun_is_idempotent(self) -> None:
        db_arg = str(self.db_path)
        export_path = Path(self._tmp.name) / "cli_m8.json"
        buf = io.StringIO()
        with redirect_stdout(buf):
            code = cli_main(["reopen", "--db", db_arg, "--export", str(export_path)])
        self.assertEqual(code, 0)
        first = json.loads(buf.getvalue())
        self.assertEqual(first["mode"], "order_reopen")
        self.assertEqual(first["report"]["counts"]["reopen_orders"], 5)
        self.assertEqual(first["report"]["counts"]["backfill_pending"], 1)
        self.assertTrue(export_path.is_file())

        # Alias subcommand against the same DB must not create a duplicate batch.
        buf2 = io.StringIO()
        with redirect_stdout(buf2):
            code2 = cli_main(["order-reopen", "--db", db_arg])
        self.assertEqual(code2, 0)
        second = json.loads(buf2.getvalue())
        self.assertEqual(second["report"]["run_id"], first["report"]["run_id"])

        fresh = FloralRecallRuntime(db_path=self.db_path, bootstrap_samples=False)
        summary = fresh.order_reopen.ledger_summary()
        self.assertEqual(summary["run_count"], 1)
        self.assertEqual(summary["decision_count"], 7)
        self.assertEqual(summary["evaluation_count"], 5)
        self.assertEqual(summary["confirmation_count"], 4)
        self.assertEqual(summary["loss_record_count"], 5)

    def test_alias_packages_and_path_constructed_standalone_service(self) -> None:
        import flower_cold_recall.confirmed_order_recall as cor_pkg
        import flower_cold_recall.order_reopen_disposition as ord_pkg
        import flower_cold_recall.post_hoc_embargo as phe_pkg
        import flower_cold_recall.sampling_embargo as se_pkg
        from flower_cold_recall.post_hoc_embargo.service import PostHocEmbargoService
        from flower_cold_recall.sampling_embargo.service import SamplingEmbargoService
        from flower_cold_recall.confirmed_order_recall.service import ConfirmedOrderRecallService
        from flower_cold_recall.order_reopen_disposition.service import OrderReopenDispositionService
        from flower_cold_recall.post_hoc_embargo.contracts import SamplingEmbargoNotice as AliasNotice

        self.assertIs(PostHocEmbargoService, OrderReopenService)
        self.assertIs(SamplingEmbargoService, OrderReopenService)
        self.assertIs(ConfirmedOrderRecallService, OrderReopenService)
        self.assertIs(OrderReopenDispositionService, OrderReopenService)
        self.assertIs(phe_pkg.PostHocEmbargoService, OrderReopenService)
        self.assertIs(se_pkg.SamplingEmbargoService, OrderReopenService)
        self.assertIs(cor_pkg.ConfirmedOrderRecallService, OrderReopenService)
        self.assertIs(ord_pkg.OrderReopenDispositionService, OrderReopenService)
        self.assertIs(AliasNotice, SamplingEmbargoNotice)

        # A bare path-string construction builds the full stack and degrades to PENDING
        # when no catalog samples are wired (no current candidate -> stays pending).
        standalone_db = Path(self._tmp.name) / "standalone.sqlite3"
        svc = PostHocEmbargoService(str(standalone_db))
        self.assertIsInstance(svc, OrderReopenService)
        report = svc.dispose(
            {
                "as_of_ts": AS_OF,
                "scope_mode": "NARROW",
                "notices": [
                    {
                        "notice_id": "NTC-STANDALONE",
                        "lot_id": "LOT-KMG-261204-01",
                        "effective_from": "2026-12-04T07:00:00Z",
                        "effective_to": "2026-12-04T15:00:00Z",
                    }
                ],
                "orders": [
                    {
                        "order_id": "ORD-STANDALONE",
                        "dest_hub": "SHA",
                        "confirmed_ts": "2026-12-04T08:00:00Z",
                        "stage": "SCHEDULED",
                        "outbound_ts": "2026-12-05T06:00:00Z",
                        "lines": [{"line_id": "L1", "lot_id": "LOT-KMG-261204-01", "stems": 200}],
                    }
                ],
            }
        )
        outcome = report.outcomes[0]
        self.assertEqual(outcome.decision.action, BOUNDARY_REOPEN)
        self.assertEqual(outcome.state, STATE_REOPENED_PENDING)
        self.assertFalse(outcome.backfill.confirmed)
        self.assertEqual(svc.ledger_summary()["order_count"], 1)


if __name__ == "__main__":
    unittest.main()
