import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import re
import threading
import unittest

import ci_smoke_issue11

REPO_ROOT = Path(__file__).resolve().parents[2]
WORKFLOW_PATH = REPO_ROOT / ".github/workflows/issue11-validation.yml"


class Issue11CiValidationTest(unittest.TestCase):
    def test_ci_workflow_pins_actions_fetches_full_history_and_covers_all_checks(self):
        self.assertTrue(WORKFLOW_PATH.is_file(), f"Missing workflow: {WORKFLOW_PATH}")
        text = WORKFLOW_PATH.read_text(encoding="utf-8")

        uses_refs = re.findall(r"^\s*-?\s*uses:\s*([^\s#]+)", text, flags=re.MULTILINE)
        self.assertGreaterEqual(len(uses_refs), 3, "Expected checkout, setup-java, and setup-python actions")
        for uses in uses_refs:
            self.assertRegex(
                uses,
                r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+@[0-9a-f]{40}$",
                f"Action must be pinned to a 40-char commit SHA: {uses}",
            )
        self.assertRegex(text, r"fetch-depth:\s*0\b")
        self.assertRegex(text, r"timeout-minutes:\s*\d+\b")
        self.assertRegex(text, r"contents:\s*read\b")
        self.assertIn("runs-on: ubuntu-24.04", text)
        self.assertIn("image: postgres:16-alpine", text)
        self.assertIn("55432:5432", text)
        self.assertRegex(text, r"""HEARTLINK_DB_TESTS:\s*["']?true["']?""")
        for required in (
            "requirements-issue11.txt",
            "./mvnw",
            "benchmark/instrumentation/pom.xml",
            "unittest discover",
            "py_compile",
            "ci_smoke_issue11.py",
        ):
            self.assertIn(required, text)

        try:
            import yaml
        except ImportError:
            yaml = None
        if yaml is not None:
            parsed = yaml.safe_load(text)
            self.assertEqual(parsed["permissions"], {"contents": "read"})
            job = parsed["jobs"]["validate"]
            self.assertEqual(job["runs-on"], "ubuntu-24.04")
            self.assertIsInstance(job.get("timeout-minutes"), int)
            self.assertLessEqual(job["timeout-minutes"], 60)
            self.assertEqual(job["services"]["postgres"]["image"], "postgres:16-alpine")
            self.assertIn("55432:5432", job["services"]["postgres"]["ports"])

            steps = job["steps"]
            checkout = next(s for s in steps if str(s.get("uses", "")).startswith("actions/checkout@"))
            self.assertEqual(checkout.get("with", {}).get("fetch-depth"), 0)

            for step in steps:
                uses = step.get("uses")
                if uses:
                    self.assertRegex(
                        uses,
                        r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+@[0-9a-f]{40}$",
                        f"Action must be pinned to a 40-char commit SHA: {uses}",
                    )

            run_blob = "\n".join(str(s.get("run", "")) for s in steps)
            for required in (
                "requirements-issue11.txt",
                "./mvnw",
                "benchmark/instrumentation/pom.xml",
                "unittest discover",
                "py_compile",
                "ci_smoke_issue11.py",
            ):
                self.assertIn(required, run_blob)
            self.assertTrue(
                any(s.get("env", {}).get("HEARTLINK_DB_TESTS") == "true" for s in steps),
                "Maven integration test step must set HEARTLINK_DB_TESTS=true",
            )

    def test_validate_smoke_result_raises_runtime_error_on_correctness_or_agent_failures(self):
        good_driver = {
            "sent_message_ids": [1, 2, 3],
            "reconciliation": {
                "missing_messages": 0,
                "duplicate_visible_messages": 0,
                "unknown_visible_messages": 0,
            },
            "stats": {
                "poll_requests": 6,
                "send_429_count": 0,
                "poll_429_count": 0,
                "sse_connections_established": 4,
                "sse_reconnects": 2,
                "sse_forbidden_content_frames": 0,
            },
            "visibility": {"p95_ms": 25.0},
        }
        good_hikari = {"version": "7.0.2", "maximum": 10}
        good_tomcat = {"max_threads": 200, "max_connections": 8192, "accept_count": 100}
        good_emits = [{"type": "chat_hint_emit", "message_id": "1", "success": True}]

        summary = ci_smoke_issue11.validate_smoke_result(
            strategy="sse",
            mode="sse",
            driver_result=good_driver,
            hikari=good_hikari,
            tomcat=good_tomcat,
            chat_emits=good_emits,
            expected_matches=4,
        )
        self.assertEqual(summary["missing"], 0)
        self.assertEqual(summary["agent_chat_hint_emits"], 1)

        bad_missing = {
            **good_driver,
            "reconciliation": {"missing_messages": 1, "duplicate_visible_messages": 0, "unknown_visible_messages": 0},
        }
        with self.assertRaises(RuntimeError):
            ci_smoke_issue11.validate_smoke_result(
                strategy="sse", mode="sse", driver_result=bad_missing,
                hikari=good_hikari, tomcat=good_tomcat, chat_emits=good_emits, expected_matches=4,
            )

        bad_unknown = {
            **good_driver,
            "reconciliation": {"missing_messages": 0, "duplicate_visible_messages": 0, "unknown_visible_messages": 1},
        }
        with self.assertRaises(RuntimeError):
            ci_smoke_issue11.validate_smoke_result(
                strategy="sse", mode="sse", driver_result=bad_unknown,
                hikari=good_hikari, tomcat=good_tomcat, chat_emits=good_emits, expected_matches=4,
            )

        with self.assertRaises(RuntimeError):
            ci_smoke_issue11.validate_smoke_result(
                strategy="sse", mode="sse", driver_result=good_driver,
                hikari=good_hikari, tomcat=good_tomcat, chat_emits=[], expected_matches=4,
            )

        with self.assertRaises(RuntimeError):
            ci_smoke_issue11.validate_smoke_result(
                strategy="baseline", mode="disabled", driver_result=good_driver,
                hikari=good_hikari, tomcat={"max_threads": 200}, chat_emits=[], expected_matches=4,
            )

    def test_seed_active_matches_via_api_creates_distinct_pairs_without_psql(self):
        next_user = [1]
        next_match = [100]
        likes = set()
        users_by_email = {}
        tokens_to_uid = {}

        class AuthSwipeHandler(BaseHTTPRequestHandler):
            def log_message(self, format, *args):
                pass

            def do_POST(self):
                raw = self.rfile.read(int(self.headers.get("Content-Length", "0")))
                body = json.loads(raw.decode("utf-8"))
                if self.path == "/api/v1/auth/register":
                    uid = next_user[0]
                    next_user[0] += 1
                    users_by_email[body["email"]] = uid
                    resp = {"id": uid, "email": body["email"], "name": body["name"], "bio": body.get("bio", "")}
                    status = 201
                elif self.path == "/api/v1/auth/login":
                    uid = users_by_email[body["email"]]
                    tok = f"tok-{uid}"
                    tokens_to_uid[tok] = uid
                    resp = {"access_token": tok, "token_type": "bearer", "expires_in": 3600, "refresh_token": f"ref-{uid}"}
                    status = 200
                elif self.path == "/api/v1/swipes":
                    tok = self.headers["Authorization"].split("Bearer ")[1]
                    swiper = tokens_to_uid[tok]
                    target = body["target_id"]
                    likes.add((swiper, target))
                    if (target, swiper) in likes:
                        mid = next_match[0]
                        next_match[0] += 1
                        resp = {"swipe_id": 1, "matched": True, "match": {"id": mid, "with_user_id": target}}
                    else:
                        resp = {"swipe_id": 1, "matched": False, "match": None}
                    status = 201
                else:
                    self.send_response(404)
                    self.end_headers()
                    return
                out = json.dumps(resp).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(out)))
                self.end_headers()
                self.wfile.write(out)

        server = ThreadingHTTPServer(("127.0.0.1", 0), AuthSwipeHandler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            matches, tokens = ci_smoke_issue11.seed_active_matches_via_api(
                f"http://127.0.0.1:{server.server_port}", pair_count=2, run_tag="unit"
            )
            self.assertEqual(len(matches), 2)
            self.assertEqual(len(tokens), 4)
            self.assertEqual([m["match_id"] for m in matches], [100, 101])
        finally:
            server.shutdown()
            server.server_close()


if __name__ == "__main__":
    unittest.main()
