"""Execute one explicitly configured Issue #11 trial; never launches a full matrix."""

import asyncio
import json
import os
import subprocess
import tempfile
import time
from pathlib import Path

from issue9_monitor import Issue9Monitor, capture_pg_stat_snapshot
from issue9_run import _git_sha, _hikari_config, _jsonl
from issue11_chat_driver import run_async_chat_workload
from issue11_metrics import (
    compute_db_read_tiers,
    evaluate_idle_db_read_target,
    reconcile_chat_delivery,
)

BENCHMARK = Path(__file__).resolve().parent


def _tomcat_settings(runtime_rows):
    settings = {
        row["setting"]: row.get("value")
        for row in runtime_rows
        if row.get("type") == "runtime_setting" and row.get("component") == "tomcat"
    }
    return settings or None


def _stop_proc(proc, timeout=20):
    if proc is None or proc.poll() is not None:
        return
    proc.terminate()
    try:
        proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=10)


def run_issue11_trial(
    *,
    plan,
    seed_doc,
    work,
    repository_root,
    dsn,
    app_pid,
    postgres_pid,
    query_db,
    preallocated_vus=64,
    max_vus=256,
    driver_command="k6",
    rate_limit_enabled=True,
):
    """Run one configured Issue #11 trial reusing Issue #9 monitor, agent, and S6 k6 driver."""
    work = Path(work)
    work.mkdir(parents=True, exist_ok=True)
    (work / "workload-plan.json").write_text(json.dumps(plan, indent=2) + "\n", encoding="utf-8")

    monitor = Issue9Monitor(dsn, app_pid, postgres_pid, work / "sampler-metrics.jsonl")
    k6_warmup_proc = [None]
    k6_measure_proc = [None]
    k6_summary_path = work / "s6-k6-summary.json"
    monitor.start()
    pg_snapshots = {}
    message_window = {
        "start_id": query_db("select coalesce(max(id), 0) from messages", fetch=True)[0][0],
        "end_id": None,
    }

    try:
        with tempfile.TemporaryDirectory(prefix="issue11-private-") as private_dir:
            private = Path(private_dir)
            s6_plan = plan.get("s6_background_plan")
            s6_plan_path = private / "s6-plan.json"
            s6_seed_path = private / "s6-seed.json"
            if s6_plan is not None:
                s6_plan_path.write_text(json.dumps(s6_plan), encoding="utf-8")
                s6_seed_path.write_text(json.dumps(seed_doc["s6_seed"]), encoding="utf-8")

            def _launch_k6(warmup_only):
                k6_env = dict(os.environ)
                summary_file = str(work / "s6-warmup-summary.json") if warmup_only else str(k6_summary_path)
                k6_env.update({
                    "ISSUE9_PLAN_FILE": str(s6_plan_path),
                    "ISSUE9_SEED_FILE": str(s6_seed_path),
                    "ISSUE9_SUMMARY_FILE": summary_file,
                    "ISSUE9_PREALLOCATED_VUS": str(preallocated_vus),
                    "ISSUE9_MAX_VUS": str(max_vus),
                    "ISSUE9_WARMUP_ONLY": "1" if warmup_only else "0",
                    "K6_VERSION": "1.0.0",
                })
                return subprocess.Popen(
                    [driver_command, "run", "--quiet", "--no-usage-report",
                     str(BENCHMARK / "measure_issue9_fairness.js")],
                    cwd=private,
                    env=k6_env,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                )

            def _on_warmup_start():
                if s6_plan is not None and plan["warmup_s"] > 0:
                    k6_warmup_proc[0] = _launch_k6(warmup_only=True)

            def _on_measure_start():
                if k6_warmup_proc[0] is not None:
                    try:
                        k6_warmup_proc[0].communicate(timeout=plan["warmup_s"] + 30)
                    except subprocess.TimeoutExpired:
                        _stop_proc(k6_warmup_proc[0])
                message_window["start_id"] = query_db(
                    "select coalesce(max(id), 0) from messages", fetch=True
                )[0][0]
                pg_snapshots["start"] = capture_pg_stat_snapshot(dsn)
                if s6_plan is not None:
                    k6_measure_proc[0] = _launch_k6(warmup_only=False)

            def _on_measure_end():
                message_window["end_id"] = query_db(
                    "select coalesce(max(id), 0) from messages", fetch=True
                )[0][0]
                pg_snapshots["end"] = capture_pg_stat_snapshot(dsn)

            driver_result = asyncio.run(run_async_chat_workload(
                base_url=seed_doc["base_url"],
                plan=plan,
                matches=seed_doc["chat_matches"],
                tokens=seed_doc["tokens"],
                on_warmup_start=_on_warmup_start,
                on_measure_start=_on_measure_start,
                on_measure_end=_on_measure_end,
            ))
            if k6_measure_proc[0] is not None:
                stdout, stderr = k6_measure_proc[0].communicate(timeout=plan["duration_s"] + 120)
                (work / "s6-k6.stdout.txt").write_text(stdout, encoding="utf-8")
                (work / "s6-k6.stderr.txt").write_text(stderr, encoding="utf-8")
    finally:
        _stop_proc(k6_warmup_proc[0])
        _stop_proc(k6_measure_proc[0])
        if "start" not in pg_snapshots:
            pg_snapshots["start"] = capture_pg_stat_snapshot(dsn)
        if "end" not in pg_snapshots:
            pg_snapshots["end"] = capture_pg_stat_snapshot(dsn)
        if message_window["end_id"] is None:
            message_window["end_id"] = query_db(
                "select coalesce(max(id), 0) from messages", fetch=True
            )[0][0]
        monitor.stop()

    db_rows = query_db(
        "select id, match_id, sender_id from messages where id > %s and id <= %s order by id",
        (message_window["start_id"], message_window["end_id"]),
        fetch=True,
    )
    committed = [{"message_id": r[0], "match_id": r[1], "sender_id": r[2]} for r in db_rows]
    emits = [
        row for row in _jsonl(work / "notification-emits.jsonl")
        if row.get("type") == "chat_hint_emit"
        and row.get("monotonic_ns", 0) >= (driver_result["measurement_started_monotonic_ns"] or 0)
    ]
    db_tiers = compute_db_read_tiers(
        pg_snapshots["start"],
        pg_snapshots["end"],
        logical_poll_requests=driver_result["stats"]["poll_requests"],
        http_response_bytes=driver_result["stats"]["poll_response_bytes"],
        duration_s=plan["duration_s"],
    )
    idle_verdict = (
        evaluate_idle_db_read_target(db_tiers, pollers=plan["pollers"])
        if plan["run_family"] == "isolated_idle" else None
    )
    runtime_rows = _jsonl(work / "runtime-settings.jsonl")
    tomcat = _tomcat_settings(runtime_rows)
    summary = {
        "metadata": {
            "application_sha": plan["application_sha"],
            "benchmark_driver_sha": _git_sha(repository_root),
            "rate_limit_enabled": bool(rate_limit_enabled),
            "plan": plan,
            "effective_pool": _hikari_config(runtime_rows) if runtime_rows else None,
            "tomcat": tomcat,
            "generated_utc_ns": time.time_ns(),
        },
        "db_read_tiers": db_tiers,
        "idle_db_read_evaluation": idle_verdict,
        "driver": {k: v for k, v in driver_result.items() if k not in ("visible_events", "client_hints")},
        "durable_db_audit": reconcile_chat_delivery(
            committed,
            driver_result["visible_events"],
            server_emits=emits,
            client_hints=driver_result["client_hints"],
        ),
        "s6_mixed_summary": json.loads(k6_summary_path.read_text(encoding="utf-8"))
        if k6_summary_path.is_file() else None,
    }
    (work / "issue11-run-summary.json").write_text(
        json.dumps(summary, indent=2, default=str) + "\n", encoding="utf-8"
    )
    return summary
