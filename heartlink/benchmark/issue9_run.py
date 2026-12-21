"""Execute one explicitly configured Issue #9 run; never launches a matrix."""

import hashlib
import json
import os
import platform
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from issue9_metrics import account_requests, reconcile_notifications, validate_metadata
from issue9_monitor import Issue9Monitor
from issue9_workload import APP_SHA, DRIVER_REFERENCE_SHA, HISTORICAL_NOTEBOOK_SHA

BENCHMARK = Path(__file__).resolve().parent


def build_agent(repository_root):
    """Build the isolated, benchmark-only javaagent before starting the app."""
    root = Path(repository_root)
    pom = root / "heartlink/benchmark/instrumentation/pom.xml"
    wrapper = root / "heartlink/mvnw"
    result = subprocess.run([str(wrapper), "-q", "-f", str(pom), "package", "-DskipTests"],
                            cwd=root / "heartlink", text=True, capture_output=True)
    if result.returncode:
        raise RuntimeError(f"benchmark agent build failed: {result.stderr[-3000:]}")
    jar = pom.parent / "target/issue9-benchmark-agent-1.0.0.jar"
    if not jar.is_file():
        raise RuntimeError("benchmark agent artifact is missing after package")
    return jar


def instrumentation_environment(work):
    work = Path(work)
    return {
        "HL_ISSUE9_HIKARI_OUTPUT": str(work / "hikari-metrics.jsonl"),
        "HL_ISSUE9_RUNTIME_OUTPUT": str(work / "runtime-settings.jsonl"),
        "HL_ISSUE9_SSE_EMIT_OUTPUT": str(work / "notification-emits.jsonl"),
    }


def _jsonl(path):
    path = Path(path)
    if not path.exists():
        return []
    rows = []
    for line in path.read_text(encoding="utf-8").splitlines():
        if line.strip():
            try:
                rows.append(json.loads(line))
            except ValueError:
                rows.append({"type": "parse_error", "line": line})
    return rows


def _source_digest(repository_root):
    root = Path(repository_root)
    paths = [
        "heartlink/benchmark/issue9_bench.ipynb",
        "heartlink/benchmark/measure_simulated_traffic.js",
        "heartlink/benchmark/measure_issue9_fairness.js",
        "heartlink/benchmark/issue9_workload.py",
        "heartlink/benchmark/issue9_anchor.py",
        "heartlink/benchmark/issue9_metrics.py",
        "heartlink/benchmark/issue9_monitor.py",
        "heartlink/benchmark/issue9_sse.py",
        "heartlink/benchmark/issue9_run.py",
        "heartlink/benchmark/instrumentation/pom.xml",
    ]
    paths.extend(str(path.relative_to(root)) for path in sorted(
        (root / "heartlink/benchmark/instrumentation/src").rglob("*.java")))
    digest = hashlib.sha256()
    for relative in paths:
        path = root / relative
        digest.update(relative.encode("utf-8") + b"\0")
        digest.update(path.read_bytes())
    return digest.hexdigest(), paths


def _git_sha(repository_root):
    return subprocess.check_output(["git", "-C", str(repository_root), "rev-parse", "HEAD"],
                                   text=True).strip()


def _tomcat_max_threads(runtime_rows):
    values = [row["value"] for row in runtime_rows
              if row.get("type") == "runtime_setting" and row.get("component") == "tomcat"
              and row.get("setting") == "max_threads"]
    if not values:
        raise ValueError("benchmark agent did not capture effective Tomcat max_threads")
    return values[-1]


def _hikari_config(runtime_rows):
    rows = [row for row in runtime_rows if row.get("type") == "hikari_effective_config"]
    if not rows:
        raise ValueError("benchmark agent did not capture effective Hikari settings")
    row = rows[-1]
    if row.get("hikaricp_version") != "7.0.2":
        raise ValueError(f"expected pinned HikariCP 7.0.2, got {row.get('hikaricp_version')}")
    return {
        "maximum": row["maximum_pool_size"],
        "minimum_idle": row["minimum_idle"],
        "connection_timeout_ms": row["connection_timeout_ms"],
        "idle_timeout_ms": row["idle_timeout_ms"],
        "max_lifetime_ms": row["max_lifetime_ms"],
        "register_mbeans": row["register_mbeans"],
        "version": row["hikaricp_version"],
        "version_evidence": row["hikaricp_version_evidence"],
    }


def run_trial(*, plan, seed_doc, work, repository_root, dsn, app_pid, postgres_pid,
              query_db, preallocated_vus, max_vus, driver_command="k6"):
    """Run one control/isolated/mixed configuration against the pinned app."""
    if plan.get("application_sha") != APP_SHA:
        raise ValueError("Issue #9 application SHA differs from the approved pin")
    if plan.get("benchmark_driver_reference_sha") != DRIVER_REFERENCE_SHA:
        raise ValueError("Issue #9 benchmark driver reference differs from the approved pin")
    if plan.get("notebook_revision") != HISTORICAL_NOTEBOOK_SHA:
        raise ValueError("historical control notebook revision differs from the approved pin")
    if not preallocated_vus or not max_vus or max_vus < preallocated_vus:
        raise ValueError("explicit preallocated/max VU capacities are required")
    work = Path(work)
    work.mkdir(parents=True, exist_ok=True)
    plan_path = work / "workload-plan.json"
    summary_path = work / "k6-summary.json"
    plan_path.write_text(json.dumps(plan, indent=2) + "\n", encoding="utf-8")
    notification_start_id = None
    monitor = Issue9Monitor(dsn, app_pid, postgres_pid, work / "sampler-metrics.jsonl")
    receiver = None
    k6 = None
    start_monotonic_ns = time.monotonic_ns()
    start_utc_ns = time.time_ns()
    with tempfile.TemporaryDirectory(prefix="issue9-private-") as private_dir:
        private = Path(private_dir)
        seed_path = private / "seed.json"
        receiver_path = private / "sse-receivers.json"
        seed_path.write_text(json.dumps(seed_doc), encoding="utf-8")
        base_url = seed_doc["base_url"].rstrip("/")
        receiver_manifest = [
            {"receiver_id": user, "url": f"{base_url}/api/v1/notifications/stream",
             "token": seed_doc["tokens"][str(user)]}
            for user in range(1, seed_doc["active_user_count"] + 1)
        ]
        receiver_path.write_text(json.dumps(receiver_manifest), encoding="utf-8")
        receiver = subprocess.Popen([sys.executable, str(BENCHMARK / "issue9_sse.py"),
                                     str(receiver_path), str(work / "notification-receipts.jsonl"),
                                     "--duration", str(plan["warmup_s"] + plan["duration_s"] + 35)],
                                    stdout=subprocess.DEVNULL, stderr=(work / "sse-receiver.log").open("w"))
        monitor.start()
        k6_env = dict(os.environ)
        k6_env.update({"ISSUE9_PLAN_FILE": str(plan_path), "ISSUE9_SEED_FILE": str(seed_path),
                       "ISSUE9_SUMMARY_FILE": str(summary_path),
                       "ISSUE9_PREALLOCATED_VUS": str(preallocated_vus),
                       "ISSUE9_MAX_VUS": str(max_vus), "K6_VERSION": "1.0.0"})
        def command_for(summary, warmup_only):
            return [driver_command, "run", "--quiet", "--no-usage-report",
                    "-e", f"ISSUE9_PLAN_FILE={plan_path}",
                    "-e", f"ISSUE9_SEED_FILE={seed_path}",
                    "-e", f"ISSUE9_SUMMARY_FILE={summary}",
                    "-e", f"ISSUE9_PREALLOCATED_VUS={preallocated_vus}",
                    "-e", f"ISSUE9_MAX_VUS={max_vus}",
                    "-e", f"ISSUE9_WARMUP_ONLY={1 if warmup_only else 0}",
                    str(BENCHMARK / "measure_issue9_fairness.js")]
        try:
            time.sleep(2)
            warmup_started_monotonic_ns = time.monotonic_ns()
            if plan["warmup_s"]:
                warmup_env = dict(k6_env, ISSUE9_WARMUP_ONLY="1",
                                  ISSUE9_SUMMARY_FILE=str(work / "warmup-summary.json"))
                warmup_command = command_for(work / "warmup-summary.json", True)
                warmup = subprocess.run(warmup_command, cwd=private, env=warmup_env, text=True,
                                         capture_output=True, timeout=plan["warmup_s"] + 35 + 600)
                (work / "k6-warmup.stdout.txt").write_text(warmup.stdout, encoding="utf-8")
                (work / "k6-warmup.stderr.txt").write_text(warmup.stderr, encoding="utf-8")
                if warmup.returncode:
                    raise RuntimeError(f"k6 warmup failed with exit code {warmup.returncode}")
            notification_start_id = query_db("select coalesce(max(id),0) from notifications", fetch=True)[0][0]
            measurement_started_monotonic_ns = time.monotonic_ns()
            k6_env["ISSUE9_WARMUP_ONLY"] = "0"
            k6 = subprocess.run(command_for(summary_path, False), cwd=private, env=k6_env,
                                text=True, capture_output=True,
                                timeout=plan["duration_s"] + 35 + 600)
            measurement_completed_monotonic_ns = time.monotonic_ns()
        finally:
            if receiver and receiver.poll() is None:
                receiver.terminate()
                try:
                    receiver.wait(timeout=20)
                except subprocess.TimeoutExpired:
                    receiver.kill()
            monitor.stop()
    (work / "k6.stdout.txt").write_text(k6.stdout if k6 else "", encoding="utf-8")
    (work / "k6.stderr.txt").write_text(k6.stderr if k6 else "", encoding="utf-8")
    if not summary_path.is_file():
        raise RuntimeError("k6 did not write the Issue #9 summary")
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    raw_notifications = query_db("""select id, user_id, match_id, created_at
                                     from notifications where id > %s order by id""",
                                 (notification_start_id,), fetch=True)
    records = [{"notification_id": row[0], "user_id": row[1], "match_id": row[2],
                "created_at": row[3]} for row in raw_notifications]
    (work / "notification-records.jsonl").write_text("".join(
        json.dumps({key: str(value) for key, value in row.items()}) + "\n" for row in records), encoding="utf-8")
    emits = [row for row in _jsonl(work / "notification-emits.jsonl")
             if row.get("type") == "notification_emit"
             and row.get("monotonic_ns", 0) >= measurement_started_monotonic_ns]
    receipts = [row for row in _jsonl(work / "notification-receipts.jsonl")
                if row.get("type") == "notification_receipt"
                and row.get("received_monotonic_ns", 0) >= measurement_started_monotonic_ns]
    delivery = reconcile_notifications(records, emits, receipts)
    op_results = {}
    for operation, metrics in summary["metrics"].items():
        counts = account_requests(scheduled=metrics["scheduled"], started=metrics["started"],
                                  completed=metrics["completed"], rejected=metrics["rejected"],
                                  timed_out=metrics["timed_out"], failed=metrics["failed"],
                                  dropped=metrics["dropped"], in_flight=metrics["in_flight"],
                                  delayed_started=metrics["delayed_started"])
        op_results[operation] = {**metrics, **counts}
    source_digest, source_paths = _source_digest(repository_root)
    runtime_rows = _jsonl(work / "runtime-settings.jsonl")
    hikari = _hikari_config(runtime_rows)
    tomcat = {"max_threads": _tomcat_max_threads(runtime_rows)}
    java = subprocess.run(["java", "-version"], text=True, capture_output=True)
    postgres = query_db("select version()", fetch=True)[0][0]
    try:
        import psutil
        memory_bytes = psutil.virtual_memory().total
    except Exception:
        memory_bytes = None
    metadata = {
        "application_sha": APP_SHA,
        "benchmark_driver_sha": _git_sha(repository_root),
        "benchmark_driver_reference_sha": DRIVER_REFERENCE_SHA,
        "benchmark_driver_source_sha256": source_digest,
        "benchmark_driver_source_files": source_paths,
        "notebook_revision": HISTORICAL_NOTEBOOK_SHA,
        "environment": {"java": (java.stderr or java.stdout).splitlines()[0],
                        "postgresql": postgres, "cpu": platform.processor() or str(os.cpu_count()),
                        "cpu_count": os.cpu_count(), "memory_bytes": memory_bytes,
                        "platform": platform.platform(), "k6": "1.0.0"},
        "effective_pool": hikari,
        "tomcat": tomcat,
        "workload": {**plan, "preallocated_vus": preallocated_vus, "max_vus": max_vus,
                     "actual_shares": {name: values["started"] / max(1, sum(x["started"] for x in op_results.values()))
                                       for name, values in op_results.items()}},
        "samplers": {"pg_activity_ms": 250, "locks_ms": 1000, "process_ms": 1000},
        "run": {"started_utc_ns": start_utc_ns, "started_monotonic_ns": start_monotonic_ns,
                "warmup_started_monotonic_ns": warmup_started_monotonic_ns,
                "measurement_started_monotonic_ns": measurement_started_monotonic_ns,
                "measurement_completed_monotonic_ns": measurement_completed_monotonic_ns,
                "k6_exit_code": k6.returncode if k6 else None,
                "notification_start_id": notification_start_id},
    }
    validate_metadata(metadata)
    (work / "metadata.json").write_text(json.dumps(metadata, indent=2, default=str) + "\n", encoding="utf-8")
    (work / "operation-metrics.json").write_text(json.dumps(op_results, indent=2) + "\n", encoding="utf-8")
    (work / "notification-delivery.json").write_text(json.dumps(delivery, indent=2) + "\n", encoding="utf-8")
    result = {"metadata": metadata, "operations": op_results, "notification_delivery": delivery,
              "k6_exit_code": k6.returncode if k6 else None}
    (work / "run-summary.json").write_text(json.dumps(result, indent=2, default=str) + "\n", encoding="utf-8")
    return result
