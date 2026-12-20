import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import threading
import unittest

from issue11_chat_driver import (
    ChatMatchClientState,
    ChatSseFrameParser,
    parse_chat_sse_frame,
    run_driver_sync_sanity,
)


class Issue11DriverTest(unittest.TestCase):
    def test_client_state_deduplicates_option_a_and_coalesces_sse_hints(self):
        state = ChatMatchClientState(match_id=42, initial_last_seen_id=10)
        # First poll returns [12, 11, 10] (descending, overlapping 10)
        added1 = state.apply_messages([{"id": 12}, {"id": 11}, {"id": 10}], observed_monotonic_ns=100)
        self.assertEqual(added1, [11, 12])
        self.assertEqual(state.last_seen_id, 12)
        self.assertEqual(state.duplicate_visible_renders, 0)

        # Idle repeat poll returns same rows -> 0 new visible, duplicate HTTP rows tracked separately
        added2 = state.apply_messages([{"id": 12}, {"id": 11}, {"id": 10}], observed_monotonic_ns=200)
        self.assertEqual(added2, [])
        self.assertGreaterEqual(state.duplicate_http_rows_seen, 2)
        self.assertEqual(state.duplicate_visible_renders, 0)

        # Stale hint (<= last_seen_id) triggers no fetch; duplicate hint is counted
        self.assertFalse(state.register_hint(12))
        self.assertTrue(state.register_hint(13))
        self.assertEqual(state.begin_fetch(), True)
        # Hint arriving while fetch is in flight marks fetch_again instead of overlapping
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


if __name__ == "__main__":
    unittest.main()
