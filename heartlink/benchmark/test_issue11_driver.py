import asyncio
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import queue
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from issue11_chat_driver import (
    ChatMatchClientState,
    ChatSseFrameParser,
    parse_chat_sse_frame,
    run_async_chat_workload,
    run_driver_sync_sanity,
)
from issue11_workload import build_issue11_plan
from issue9_workload import build_anchor_document
import issue11_run


class Issue11DriverTest(unittest.TestCase):
    def test_client_state_deduplicates_option_a_and_coalesces_sse_hints(self):
        state = ChatMatchClientState(match_id=42, initial_last_seen_id=10)
        # First poll returns [12, 11, 10] (descending, overlapping 10)
        added1 = state.apply_messages([{"id": 12}, {"id": 11}, {"id": 10}], observed_monotonic_ns=100)
        self.assertEqual(added1, [11, 12])
        self.assertEqual(state.last_seen_id, 12)

        # Idle repeat poll returns same rows -> 0 new visible, duplicate HTTP rows tracked separately
        added2 = state.apply_messages([{"id": 12}, {"id": 11}, {"id": 10}], observed_monotonic_ns=200)
        self.assertEqual(added2, [])
        self.assertGreaterEqual(state.duplicate_http_rows_seen, 2)

        # Stale hint (<= last_seen_id) triggers no fetch; two new hints in same chunk coalesce
        self.assertFalse(state.register_hint(12))
        self.assertTrue(state.register_hint(13))
        # Second hint before fetch task even begins must coalesce instead of spawning overlapping fetch
        self.assertFalse(state.register_hint(14))
        self.assertTrue(state.finish_fetch_needs_retry())
        self.assertEqual(state.duplicate_hints, 0)
        state.register_hint(14)
        self.assertEqual(state.duplicate_hints, 1)

    def test_parses_chat_hint_sse_frames_and_rejects_leaked_content(self):
        frame = parse_chat_sse_frame([
            "id: 124",
            "event: message.created",
            'data: {"match_id":42,"message_id":124}',
        ])
        self.assertEqual(frame["event_name"], "message.created")
        self.assertEqual(frame["match_id"], 42)
        self.assertEqual(frame["message_id"], 124)
        self.assertFalse(frame["contains_forbidden_content"])

        leaked = parse_chat_sse_frame([
            "id: 125",
            "event: message.created",
            'data: {"match_id":42,"message_id":125,"content":"oops"}',
        ])
        self.assertTrue(leaked["contains_forbidden_content"])

        parser = ChatSseFrameParser()
        events = parser.feed(b": connected\nretry: 3000\n\nid: 124\nevent: message.created\n"
                             b'data: {"match_id":42,"message_id":124}\n\n')
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]["message_id"], 124)

    def test_local_http_sanity_exercises_baseline_cursor_and_sse_reconnect_catchup(self):
        store = {42: [{"id": 1, "sender_id": 1, "content": "seed-1", "created_at": "2026-12-20T00:00:00Z"}]}
        lock = threading.Lock()
        next_id = [2]

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format, *args):
                pass

            def do_POST(self):
                length = int(self.headers.get("Content-Length", "0"))
                payload = json.loads(self.rfile.read(length).decode("utf-8"))
                with lock:
                    mid = next_id[0]
                    next_id[0] += 1
                    row = {"id": mid, "sender_id": 1, "content": payload["content"],
                           "created_at": "2026-12-20T00:00:01Z"}
                    store[42].append(row)
                body = json.dumps(row).encode("utf-8")
                self.send_response(201)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_GET(self):
                if self.path.startswith("/api/v1/experimental/matches/42/messages"):
                    after = 0
                    limit = 2
                    if "after=" in self.path:
                        after = int(self.path.split("after=")[1].split("&")[0])
                    if "limit=" in self.path:
                        limit = int(self.path.split("limit=")[1].split("&")[0])
                    with lock:
                        rows = [r for r in store[42] if r["id"] > after]
                    items = rows[:limit]
                    next_after = items[-1]["id"] if len(rows) > limit else None
                    resp = {"items": items, "next_before": None, "next_after": next_after}
                elif self.path.startswith("/api/v1/matches/42/messages"):
                    with lock:
                        rows = list(reversed(store[42]))[:20]
                    resp = {"items": rows, "next_before": None}
                else:
                    self.send_response(404)
                    self.end_headers()
                    return
                body = json.dumps(resp).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            base_url = f"http://127.0.0.1:{server.server_port}"
            for strategy in ("baseline", "cursor", "sse"):
                result = run_driver_sync_sanity(
                    base_url=base_url,
                    strategy=strategy,
                    match_id=42,
                    sender_token="tok-a",
                    recipient_token="tok-b",
                    send_count=5,
                    page_limit=2,
                )
                self.assertEqual(len(result["committed_ids"]), 5)
                self.assertEqual(result["missing_messages"], 0)
                self.assertEqual(result["duplicate_visible_messages"], 0)
                self.assertGreater(result["http_poll_requests"], 0)
                self.assertGreater(result["http_response_bytes"], 0)
        finally:
            server.shutdown()
            server.server_close()

    def test_async_sse_handles_hint_before_post_201_and_rotates_reconnect_churn(self):
        try:
            import aiohttp  # noqa: F401
        except ImportError:
            self.skipTest("aiohttp not installed in this Python interpreter")

        lock = threading.Lock()
        store = {101: [], 102: [], 103: [], 104: []}
        recipient_for_match = {101: 11, 102: 12, 103: 13, 104: 14}
        next_id = [1]
        streams = {11: [], 12: [], 13: [], 14: []}

        class AsyncMockHandler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, format, *args):
                pass

            def do_POST(self):
                match_id = int(self.path.split("/matches/")[1].split("/")[0])
                length = int(self.headers.get("Content-Length", "0"))
                payload = json.loads(self.rfile.read(length).decode("utf-8"))
                with lock:
                    mid = next_id[0]
                    next_id[0] += 1
                    row = {"id": mid, "sender_id": 1, "content": payload["content"],
                           "created_at": "2026-12-20T00:00:01Z"}
                    store[match_id].append(row)
                    recip = recipient_for_match[match_id]
                    hint = f"id: {mid}\nevent: message.created\ndata: {{\"match_id\":{match_id},\"message_id\":{mid}}}\n\n"
                    for q in list(streams[recip]):
                        q.put(hint)
                # Intentionally delay POST 201 return AFTER emitting SSE hint so SSE+catch-up
                # completes before POST 201 returns (reproduces localhost race!).
                time.sleep(0.03)
                body = json.dumps(row).encode("utf-8")
                self.send_response(201)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_GET(self):
                if self.path.startswith("/api/v1/experimental/chat/stream"):
                    uid = int(self.headers.get("Authorization", "").split("tok-")[-1])
                    q = queue.Queue()
                    with lock:
                        streams[uid].append(q)
                    self.send_response(200)
                    self.send_header("Content-Type", "text/event-stream")
                    self.send_header("Cache-Control", "no-cache")
                    self.send_header("Connection", "close")
                    self.end_headers()
                    try:
                        self.wfile.write(b": connected\nretry: 3000\n\n")
                        self.wfile.flush()
                        while True:
                            try:
                                frame = q.get(timeout=0.5)
                            except queue.Empty:
                                continue
                            if frame is None:
                                break
                            self.wfile.write(frame.encode("utf-8"))
                            self.wfile.flush()
                    except OSError:
                        pass
                    finally:
                        with lock:
                            if q in streams[uid]:
                                streams[uid].remove(q)
                    return

                match_id = int(self.path.split("/matches/")[1].split("/")[0])
                after = int(self.path.split("after=")[1].split("&")[0]) if "after=" in self.path else 0
                with lock:
                    rows = [r for r in store[match_id] if r["id"] > after]
                body = json.dumps({"items": rows[:50], "next_before": None,
                                   "next_after": rows[49]["id"] if len(rows) > 50 else None}).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        server = ThreadingHTTPServer(("127.0.0.1", 0), AsyncMockHandler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            base_url = f"http://127.0.0.1:{server.server_port}"
            plan = {
                "strategy": "sse",
                "warmup_s": 0.1,
                "duration_s": 0.85,
                "drain_s": 0.25,
                "poll_interval_s": 2.0,
                "active_send_rate_per_s": 8.0,
                "seed": 42,
                "reconnect_churn": {"churn_fraction": 0.5, "interval_s": 0.25},
            }
            matches = [
                {"match_id": mid, "sender_id": idx + 1, "recipient_id": recip, "initial_last_seen_id": 0}
                for idx, (mid, recip) in enumerate(recipient_for_match.items())
            ]
            tokens = {str(u): f"tok-{u}" for u in range(1, 20)}
            res = asyncio.run(run_async_chat_workload(
                base_url=base_url, plan=plan, matches=matches, tokens=tokens
            ))
            # Non-negative visibility even when hint+catchup beat POST 201 return!
            self.assertGreater(res["visibility"]["count"], 0)
            self.assertGreaterEqual(res["visibility"]["p50_ms"], 0.0)
            self.assertEqual(res["reconciliation"]["missing_messages"], 0)
            self.assertEqual(res["reconciliation"]["duplicate_visible_messages"], 0)
            # Rotating reconnect churn must fire across multiple waves even on idle streams
            self.assertGreaterEqual(res["stats"]["sse_reconnects"], 3)
            # 4-stage latency breakdown must be populated with received_monotonic_ns
            self.assertIn("stage_latencies_ms", res)
            self.assertGreater(res["stage_latencies_ms"]["send_to_hint"]["count"], 0)
            self.assertIn("chat_request_accounting", res)
        finally:
            with lock:
                for qs in streams.values():
                    for q in qs:
                        q.put(None)
            server.shutdown()
            server.server_close()

    def test_issue11_run_aligns_mixed_k6_phases_and_bounds_db_audit_window(self):
        anchor32 = build_anchor_document(32, [
            {"trial_id": "s6-32-a", "duration_s": 30,
             "operation_counts": {"recommendations": 600, "swipes": 3000, "matches": 120},
             "raw_bundle_sha256": "a" * 64},
            {"trial_id": "s6-32-b", "duration_s": 30,
             "operation_counts": {"recommendations": 630, "swipes": 3150, "matches": 126},
             "raw_bundle_sha256": "b" * 64},
            {"trial_id": "s6-32-c", "duration_s": 30,
             "operation_counts": {"recommendations": 660, "swipes": 3300, "matches": 132},
             "raw_bundle_sha256": "c" * 64},
        ])
        plan = build_issue11_plan(
            strategy="cursor", run_family="mixed", pollers=200, history_size=0,
            application_sha="a" * 40, warmup_s=1, duration_s=2, drain_s=1, s6_anchor=anchor32,
        )
        launched_k6 = []

        class FakeProc:
            def __init__(self, cmd, **kwargs):
                env = kwargs.get("env", {})
                launched_k6.append((env.get("ISSUE9_WARMUP_ONLY"), env.get("ISSUE9_SUMMARY_FILE")))
                self.returncode = 0

            def poll(self): return 0
            def communicate(self, timeout=None): return ("ok", "")
            def terminate(self): pass
            def wait(self, timeout=None): return 0
            def kill(self): pass

        class FakeMonitor:
            def __init__(self, *args, **kwargs): pass
            def start(self): pass
            def stop(self): pass

        async def fake_async_driver(*, base_url, plan, matches, tokens,
                                    on_warmup_start=None, on_measure_start=None, on_measure_end=None):
            if on_warmup_start:
                on_warmup_start()
            if on_measure_start:
                on_measure_start()
            if on_measure_end:
                on_measure_end()
            return {
                "strategy": "cursor",
                "measurement_started_monotonic_ns": 100,
                "measurement_completed_monotonic_ns": 200,
                "sent_message_ids": [11, 12],
                "stats": {"poll_requests": 4, "poll_errors": 0, "poll_429_count": 0,
                          "poll_response_bytes": 400, "send_requests": 2, "send_errors": 0,
                          "send_429_count": 0},
                "chat_request_accounting": {},
                "visibility": {"count": 2, "p50_ms": 10.0, "p95_ms": 12.0, "p99_ms": 12.0, "max_ms": 12.0},
                "stage_latencies_ms": {},
                "reconciliation": {"missing_messages": 0, "duplicate_visible_messages": 0, "correctness_passed": True},
                "visible_events": [{"message_id": 11, "visible_monotonic_ns": 150},
                                   {"message_id": 12, "visible_monotonic_ns": 180}],
                "client_hints": [],
                "duplicate_http_rows_seen": 0,
            }

        db_queries = []

        def fake_query_db(sql, params=None, fetch=False):
            db_queries.append((sql.lower(), params))
            if "max(id)" in sql.lower():
                return [(10,)] if len(db_queries) <= 2 else [(12,)]
            # Return bounded rows 11..12 only
            return [(11, 1, 1), (12, 1, 1)]

        fake_snap = {
            "database": {"xact_commit": 0, "xact_rollback": 0, "blks_read": 0, "blks_hit": 0,
                         "tup_returned": 0, "tup_fetched": 0},
            "tables": {}, "io": {}, "pg_stat_statements_available": False, "sql_select_calls": None,
        }

        with tempfile.TemporaryDirectory() as tmp:
            with patch.object(issue11_run, "Issue9Monitor", FakeMonitor), \
                 patch.object(issue11_run, "capture_pg_stat_snapshot", return_value=fake_snap), \
                 patch.object(issue11_run, "run_async_chat_workload", side_effect=fake_async_driver), \
                 patch.object(issue11_run, "_git_sha", return_value="b" * 40), \
                 patch.object(issue11_run.subprocess, "Popen", side_effect=FakeProc):
                summary = issue11_run.run_issue11_trial(
                    plan=plan,
                    seed_doc={"base_url": "http://127.0.0.1:8080", "chat_matches": [], "tokens": {}, "s6_seed": {}},
                    work=tmp,
                    repository_root=tmp,
                    dsn="unused",
                    app_pid=1,
                    postgres_pid=2,
                    query_db=fake_query_db,
                    rate_limit_enabled=True,
                )
        # k6 ran warmup first (ISSUE9_WARMUP_ONLY=1) and then measurement (ISSUE9_WARMUP_ONLY=0)
        self.assertEqual([flag for flag, _ in launched_k6], ["1", "0"])
        # DB audit bounded by both start_id and end_id (no post-window leakage)
        audit_sql = [sql for sql, _ in db_queries if "from messages where" in sql][0]
        self.assertIn("id <=", audit_sql)
        self.assertTrue(summary["durable_db_audit"]["correctness_passed"])
        self.assertTrue(summary["metadata"]["rate_limit_enabled"])


if __name__ == "__main__":
    unittest.main()
