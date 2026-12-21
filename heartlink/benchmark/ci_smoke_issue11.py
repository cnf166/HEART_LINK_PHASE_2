"""CI and local startup smoke check for Issue #11 experimental delivery strategies.

Boots the packaged Spring Boot fat JAR with the packaged Issue #9 benchmark javaagent
against a DISPOSABLE PostgreSQL 16 test database (`ddl-auto=create-drop` wipes all
tables on start/stop!) for disabled, cursor, and sse modes, seeds active matches through
the public REST API, and runs the real aiohttp async driver briefly.

Pipeline verification only — never run against a seeded benchmark database and never
represent output from this script as official benchmark performance evidence.
"""

import argparse
import asyncio
import json
import os
import shutil
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

from issue9_run import _hikari_config, _jsonl, instrumentation_environment
from issue11_chat_driver import run_async_chat_workload
from issue11_run import _stop_proc, _tomcat_settings
from issue11_workload import STRATEGIES, STRATEGY_EXPERIMENT_MODES

JWT_SECRET = "issue11-ci-smoke-secret-at-least-32-bytes"


def _require(condition, message):
    if not condition:
        raise RuntimeError(message)


def _http_json(method, url, payload=None, token=None, timeout=10):
    headers = {"Accept": "application/json"}
    data = None
    if payload is not None:
        headers["Content-Type"] = "application/json"
        data = json.dumps(payload).encode("utf-8")
    if token is not None:
        headers["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read()
        return resp.status, json.loads(raw.decode("utf-8")) if raw else {}


def seed_active_matches_via_api(base_url, *, pair_count=4, run_tag="ci"):
    """Register 2*pair_count users and form active matches via mutual likes."""
    base = base_url.rstrip("/")
    users = []
    tokens = {}
    for idx in range(2 * pair_count):
        email = f"smoke-{run_tag}-{idx}@bench.test"
        password = "smoke-password-123"
        status, reg = _http_json(
            "POST",
            f"{base}/api/v1/auth/register",
            payload={"email": email, "password": password, "name": f"Smoke {idx}", "bio": "ci"},
        )
        _require(status == 201, f"register failed with status {status}")
        uid = int(reg["id"])
        l_status, login = _http_json(
            "POST",
            f"{base}/api/v1/auth/login",
            payload={"email": email, "password": password},
        )
        _require(l_status == 200, f"login failed with status {l_status}")
        users.append(uid)
        tokens[str(uid)] = login["access_token"]

    matches = []
    for pair in range(pair_count):
        a = users[2 * pair]
        b = users[2 * pair + 1]
        s1, _ = _http_json(
            "POST", f"{base}/api/v1/swipes", payload={"target_id": b, "action": "like"}, token=tokens[str(a)]
        )
        _require(s1 == 201, f"first like failed with status {s1}")
        s2, second = _http_json(
            "POST", f"{base}/api/v1/swipes", payload={"target_id": a, "action": "like"}, token=tokens[str(b)]
        )
        _require(s2 == 201 and second.get("matched"), f"mutual like failed: status={s2}, body={second}")
        match_id = int(second["match"]["id"])
        matches.append({
            "match_id": match_id,
            "sender_id": a,
            "recipient_id": b,
            "initial_last_seen_id": 0,
        })
    return matches, tokens


def validate_smoke_result(*, strategy, mode, driver_result, hikari, tomcat, chat_emits, expected_matches):
    """Validate correctness and instrumentation invariants (safe under python -O)."""
    recon = driver_result["reconciliation"]
    stats = driver_result["stats"]
    _require(len(driver_result["sent_message_ids"]) > 0, f"{strategy}: expected >= 1 sent message")
    _require(recon["missing_messages"] == 0, f"{strategy}: missing_messages={recon['missing_messages']}")
    _require(
        recon["duplicate_visible_messages"] == 0,
        f"{strategy}: duplicate_visible_messages={recon['duplicate_visible_messages']}",
    )
    _require(
        recon.get("unknown_visible_messages", 0) == 0,
        f"{strategy}: unknown_visible_messages={recon.get('unknown_visible_messages')}",
    )
    _require(stats["send_429_count"] == 0, f"{strategy}: unexpected send 429s")
    _require(stats["poll_429_count"] == 0, f"{strategy}: unexpected poll 429s")
    _require(hikari and hikari.get("version") == "7.0.2", f"{strategy}: unexpected Hikari config {hikari}")
    for key in ("max_threads", "max_connections", "accept_count"):
        _require(tomcat and tomcat.get(key) is not None, f"{strategy}: missing Tomcat {key} in {tomcat}")
    if strategy == "sse":
        _require(
            stats["sse_connections_established"] >= expected_matches,
            f"sse: expected >= {expected_matches} connections, got {stats['sse_connections_established']}",
        )
        _require(stats["sse_reconnects"] >= 2, f"sse: expected >= 2 reconnects, got {stats['sse_reconnects']}")
        _require(stats["sse_forbidden_content_frames"] == 0, "sse: forbidden content leaked in SSE frame")
        _require(len(chat_emits) > 0, "sse: expected Issue9Agent chat_hint_emit observations")
    return {
        "strategy": strategy,
        "mode": mode,
        "sent": len(driver_result["sent_message_ids"]),
        "missing": recon["missing_messages"],
        "duplicate_visible": recon["duplicate_visible_messages"],
        "visibility_p95_ms": (
            round(driver_result["visibility"]["p95_ms"], 2)
            if driver_result["visibility"]["p95_ms"] is not None else None
        ),
        "poll_requests": stats["poll_requests"],
        "sse_reconnects": stats["sse_reconnects"],
        "agent_chat_hint_emits": len(chat_emits),
        "hikari_max": hikari["maximum"],
        "tomcat": tomcat,
    }


def _log_tail(app_log):
    return app_log.read_text(encoding="utf-8", errors="replace")[-2000:] if app_log.exists() else ""


def _wait_ready(port, proc, app_log, timeout=60.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"App exited prematurely ({proc.returncode}):\n{_log_tail(app_log)}")
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/v3/api-docs", timeout=2) as resp:
                if resp.status == 200:
                    return
        except (urllib.error.URLError, TimeoutError, OSError):
            time.sleep(0.5)
    raise RuntimeError(f"App did not become ready on port {port} within {timeout}s:\n{_log_tail(app_log)}")


def _assert_404(url, token):
    req = urllib.request.Request(url, headers={"Authorization": f"Bearer {token}"})
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            raise RuntimeError(f"Expected HTTP 404 for {url}, got {resp.status}")
    except urllib.error.HTTPError as err:
        try:
            if err.code == 404:
                return
            raise RuntimeError(f"Expected HTTP 404 for {url}, got {err.code}") from err
        finally:
            err.close()


def run_smoke_mode(runtime_cfg, *, strategy, mode, port, pair_count=4):
    with tempfile.TemporaryDirectory(prefix=f"issue11-ci-smoke-{strategy}-") as tmp:
        work = Path(tmp)
        env = dict(os.environ)
        env.update(instrumentation_environment(work))
        env.update({
            "CHAT_EXPERIMENT_MODE": mode,
            "JWT_SECRET": JWT_SECRET,
            "RATE_LIMIT_ENABLED": "true",
            "DB_ADMISSION_ENABLED": "false",
            "SPRING_DATASOURCE_URL": runtime_cfg["jdbc_url"],
            "SPRING_DATASOURCE_USERNAME": runtime_cfg["db_user"],
            "SPRING_DATASOURCE_PASSWORD": runtime_cfg["db_password"],
        })
        app_log = work / "app.log"
        cmd = [
            runtime_cfg["java_bin"],
            f"-javaagent:{runtime_cfg['agent_jar']}",
            "-Xms256m", "-Xmx512m",
            "-jar", str(runtime_cfg["app_jar"]),
            f"--server.port={port}",
            "--spring.jpa.hibernate.ddl-auto=create-drop",
        ]
        with app_log.open("w", encoding="utf-8") as log_handle:
            proc = subprocess.Popen(cmd, env=env, stdout=log_handle, stderr=subprocess.STDOUT)
            try:
                _wait_ready(port, proc, app_log)
                base_url = f"http://127.0.0.1:{port}"
                matches, tokens = seed_active_matches_via_api(
                    base_url, pair_count=pair_count, run_tag=f"{strategy}-{port}"
                )
                if mode == "disabled":
                    first_match = matches[0]["match_id"]
                    first_tok = tokens[str(matches[0]["sender_id"])]
                    _assert_404(f"{base_url}/api/v1/experimental/matches/{first_match}/messages?after=0", first_tok)
                    _assert_404(f"{base_url}/api/v1/experimental/chat/stream", first_tok)

                plan = {
                    "strategy": strategy,
                    "warmup_s": 0.5,
                    "duration_s": 2.0,
                    "drain_s": 1.0,
                    "poll_interval_s": 0.5,
                    "active_send_rate_per_s": 4.0,
                    "seed": 42,
                    "reconnect_churn": {"churn_fraction": 0.5, "interval_s": 0.7} if strategy == "sse" else None,
                }
                driver_result = asyncio.run(run_async_chat_workload(
                    base_url=base_url,
                    plan=plan,
                    matches=matches,
                    tokens=tokens,
                ))
                runtime_rows = _jsonl(work / "runtime-settings.jsonl")
                emits = [r for r in _jsonl(work / "notification-emits.jsonl") if r.get("type") == "chat_hint_emit"]
                hikari = _hikari_config(runtime_rows)
                tomcat = _tomcat_settings(runtime_rows)
                return validate_smoke_result(
                    strategy=strategy,
                    mode=mode,
                    driver_result=driver_result,
                    hikari=hikari,
                    tomcat=tomcat,
                    chat_emits=emits,
                    expected_matches=pair_count,
                )
            finally:
                _stop_proc(proc, timeout=15)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--app-jar", type=Path, required=True)
    parser.add_argument("--agent-jar", type=Path, required=True)
    parser.add_argument("--java", default=shutil.which("java") or "java")
    parser.add_argument("--jdbc-url", default="jdbc:postgresql://localhost:55432/heartlink_test")
    parser.add_argument("--db-user", default="postgres")
    parser.add_argument("--db-password", default=None,
                        help="Database password (defaults to SMOKE_DB_PASSWORD env var or 'test')")
    parser.add_argument("--base-port", type=int, default=18080)
    args = parser.parse_args()

    runtime_cfg = {
        "app_jar": args.app_jar,
        "agent_jar": args.agent_jar,
        "java_bin": args.java,
        "jdbc_url": args.jdbc_url,
        "db_user": args.db_user,
        "db_password": args.db_password if args.db_password is not None else os.environ.get("SMOKE_DB_PASSWORD", "test"),
    }
    for idx, strategy in enumerate(STRATEGIES):
        mode = STRATEGY_EXPERIMENT_MODES[strategy]
        summary = run_smoke_mode(runtime_cfg, strategy=strategy, mode=mode, port=args.base_port + idx)
        print(json.dumps(summary))
    print("ISSUE11_CI_SMOKE_OK")


if __name__ == "__main__":
    main()
