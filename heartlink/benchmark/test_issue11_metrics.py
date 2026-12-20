import unittest

from issue9_monitor import capture_pg_stat_snapshot
from issue11_metrics import (
    compute_db_read_tiers,
    compute_visibility_metrics,
    evaluate_idle_db_read_target,
    evaluate_mixed_impact,
    reconcile_chat_delivery,
    summarize_trials,
)


class Issue11MetricsTest(unittest.TestCase):
    def _snapshot(self, *, xact_commit=0, blks_read=0, blks_hit=0,
                  users_idx_scan=0, matches_idx_scan=0, messages_idx_scan=0,
                  messages_idx_fetch=0, heap_read=0, idx_read=0, sql_selects=None):
        snap = {
            "database": {
                "xact_commit": xact_commit,
                "xact_rollback": 0,
                "blks_read": blks_read,
                "blks_hit": blks_hit,
                "tup_returned": messages_idx_fetch,
                "tup_fetched": messages_idx_fetch,
                "deadlocks": 0,
            },
            "tables": {
                "users": {"seq_scan": 0, "seq_tup_read": 0, "idx_scan": users_idx_scan, "idx_tup_fetch": users_idx_scan},
                "matches": {"seq_scan": 0, "seq_tup_read": 0, "idx_scan": matches_idx_scan, "idx_tup_fetch": matches_idx_scan},
                "messages": {"seq_scan": 0, "seq_tup_read": 0, "idx_scan": messages_idx_scan, "idx_tup_fetch": messages_idx_fetch},
            },
            "io": {
                "users": {"heap_blks_read": 0, "heap_blks_hit": users_idx_scan, "idx_blks_read": 0, "idx_blks_hit": users_idx_scan},
                "matches": {"heap_blks_read": 0, "heap_blks_hit": matches_idx_scan, "idx_blks_read": 0, "idx_blks_hit": matches_idx_scan},
                "messages": {"heap_blks_read": heap_read, "heap_blks_hit": messages_idx_scan, "idx_blks_read": idx_read, "idx_blks_hit": messages_idx_scan},
            },
            "pg_stat_statements_available": sql_selects is not None,
            "sql_select_calls": sql_selects,
        }
        return snap

    def test_cursor_polling_zero_rows_does_not_pass_idle_db_read_target(self):
        start = self._snapshot()
        # 1,000 idle chats over 60 s -> 30,000 logical polls, 90,000 SQL SELECTs, 0 message rows, 0 physical reads
        end = self._snapshot(
            xact_commit=30_000,
            blks_read=0,
            blks_hit=180_000,
            users_idx_scan=30_000,
            matches_idx_scan=30_000,
            messages_idx_scan=30_000,
            messages_idx_fetch=0,
            sql_selects=90_000,
        )
        tiers = compute_db_read_tiers(start, end, logical_poll_requests=30_000,
                                      http_response_bytes=1_500_000, duration_s=60.0)
        self.assertAlmostEqual(tiers["tier1_logical_poll_reads_per_s"], 500.0)
        self.assertAlmostEqual(tiers["tier2_sql_select_executions_per_s"], 1500.0)
        self.assertEqual(tiers["tier3_messages_rows_read"], 0)
        self.assertEqual(tiers["tier4_physical_blks_read"], 0)

        verdict = evaluate_idle_db_read_target(tiers, pollers=1000)
        self.assertTrue(verdict["unit_ambiguity_disclosed"])
        self.assertFalse(verdict["passes_logical_poll_target"])
        self.assertFalse(verdict["passes_sql_select_target"])
        self.assertFalse(verdict["passes_conservative_target"])

    def test_idle_sse_zero_reads_passes_both_logical_and_sql_targets(self):
        start = self._snapshot()
        end = self._snapshot()
        tiers = compute_db_read_tiers(start, end, logical_poll_requests=0,
                                      http_response_bytes=0, duration_s=60.0)
        verdict = evaluate_idle_db_read_target(tiers, pollers=1000)
        self.assertTrue(verdict["passes_logical_poll_target"])
        self.assertTrue(verdict["passes_sql_select_target"])
        self.assertTrue(verdict["passes_conservative_target"])

    def test_visibility_metrics_and_four_stage_reconciliation_audit(self):
        vis = compute_visibility_metrics([10.0, 20.0, 30.0, 40.0, 1500.0])
        self.assertEqual(vis["count"], 5)
        self.assertLessEqual(vis["p95_ms"], 2000.0)
        self.assertTrue(vis["passes_visibility_target"])

        slow = compute_visibility_metrics([100.0, 2500.0, 3000.0])
        self.assertFalse(slow["passes_visibility_target"])

        committed = [{"message_id": 101}, {"message_id": 102}, {"message_id": 103}]
        visible = [
            {"message_id": 101, "visible_monotonic_ns": 1000},
            {"message_id": 102, "visible_monotonic_ns": 2000},
            {"message_id": 103, "visible_monotonic_ns": 3000},
        ]
        emits = [
            {"message_id": "101", "success": True},
            {"message_id": "102", "success": True},
            {"message_id": "103", "success": False},
        ]
        hints = [
            {"message_id": "101"},
            {"message_id": "101"},  # duplicate raw hint allowed when client deduplicates
            {"message_id": "102"},
        ]
        audit = reconcile_chat_delivery(committed, visible, server_emits=emits, client_hints=hints)
        self.assertEqual(audit["missing_messages"], 0)
        self.assertEqual(audit["duplicate_visible_messages"], 0)
        self.assertEqual(audit["duplicate_hints_received"], 1)
        self.assertEqual(audit["emit_failures"], 1)
        self.assertTrue(audit["correctness_passed"])

        # Missing message or duplicate client-visible render fails audit
        bad_audit = reconcile_chat_delivery(
            committed,
            [{"message_id": 101}, {"message_id": 101}],
        )
        self.assertEqual(bad_audit["missing_messages"], 2)
        self.assertEqual(bad_audit["duplicate_visible_messages"], 1)
        self.assertFalse(bad_audit["correctness_passed"])

    def test_mixed_impact_and_borderline_trial_rule(self):
        impact = evaluate_mixed_impact(mixed_p95_ms=60.0, control_p95_ms=50.0)
        self.assertAlmostEqual(impact["delta_ms"], 10.0)
        self.assertAlmostEqual(impact["increase_pct"], 20.0)

        borderline = summarize_trials([1800.0, 1950.0, 2050.0], threshold=2000.0)
        self.assertEqual(borderline["median"], 1950.0)
        self.assertTrue(borderline["borderline_rerun_required"])

        clear_pass = summarize_trials([40.0, 45.0, 50.0], threshold=2000.0)
        self.assertFalse(clear_pass["borderline_rerun_required"])

    def test_capture_pg_stat_snapshot_uses_readonly_connection_and_handles_missing_pg_stat_statements(self):
        class FakeCursor:
            def __init__(self):
                self.step = 0

            def execute(self, sql, params=None):
                if "pg_stat_statements" in sql:
                    raise RuntimeError("relation pg_stat_statements does not exist")
                self.last = sql

            def fetchone(self):
                return (10, 0, 2, 100, 50, 20, 0)

            def fetchall(self):
                if "pg_statio_user_tables" in self.last:
                    return [("messages", 1, 9, 2, 8)]
                return [("messages", 0, 0, 5, 20)]

            def close(self):
                pass

        class FakeConnection:
            def __init__(self):
                self.session_args = None
                self.closed = False

            def set_session(self, **kwargs):
                self.session_args = kwargs

            def cursor(self):
                return FakeCursor()

            def close(self):
                self.closed = True

        conn = FakeConnection()
        snap = capture_pg_stat_snapshot("unused", pg_connect=lambda dsn: conn)
        self.assertEqual(conn.session_args, {"readonly": True, "autocommit": True})
        self.assertTrue(conn.closed)
        self.assertFalse(snap["pg_stat_statements_available"])
        self.assertEqual(snap["tables"]["messages"]["idx_scan"], 5)
        self.assertEqual(snap["io"]["messages"]["heap_blks_read"], 1)
        self.assertEqual(snap["database"]["deadlocks"], 0)


if __name__ == "__main__":
    unittest.main()
