# Issue #11 — Kaggle Execution Handoff and Prerequisite Gate

Status: **`NOT_READY` for full benchmark matrix execution.** Code, automated PostgreSQL 16 tests, benchmark instrumentation, pinned `aiohttp` runtime, and CI validation are complete, but official execution remains gated on (1) team confirmation of provisional benchmark parameters and (2) external Kaggle evidence (`S6 C=32` anchor + paired instrumentation overhead).

Do **not** substitute local smoke checks, `QUICK` runs, or summary CSVs for raw Kaggle evidence. Do **not** activate any experimental strategy as the production default (`CHAT_EXPERIMENT_MODE=disabled` remains default until Issue #12).

---

## 1. Pinned repository and commit references

| Role | Immutable reference | Notes |
|---|---|---|
| Repository | `https://github.com/cnf166/HEART_LINK_PHASE_2` | Single-instance Spring Boot + PostgreSQL 16 scope only. |
| Issue #11 branch | `experiment/issue-11-chat-delivery-strategies` | Preserves production polling unchanged when `CHAT_EXPERIMENT_MODE=disabled`. |
| Branch base (`origin/main-phase-2`) | `7918bf497aa5806a9dfc849adb6a706674858a4a` | Includes Issue #9 harness preflight and Issue #10 admission control. |
| Issue #11 implementation commits | `db8d4a6009bada2ece9d30da5cf2cdfec90086b3` → `632b4c9c6acc68d737144b6200c630d3a25e79c7` → current `HEAD` | Pin exact `HEAD` SHA (`git rev-parse HEAD`) as both `application_sha` and `benchmark_driver_sha` in every Issue #11 run bundle. |
| Historical S1–S7 notebook | `1080aea8722c4a0d8efeedb9fc90ac4e31c73f6d` | Source of inherited `S7_HIST`, `S7_POLLERS`, `S7_POLL_S`, and unchanged historical S6 control. |
| Issue #9 S6 anchor app pin | `04417353469a4a4f837cbcb948d962204be9c972` | Required by [issue9_workload.py](../../../heartlink/benchmark/issue9_workload.py) for validated S6 anchor provenance. |
| Unmerged Phase 2 technical spec | `origin/spec/agent` (`94188b3`, `docs/phase-2-technical-spec.md`) | References S7 chat histories/pollers and warmup/run durations, but is not merged into `main-phase-2`. |

---

## 2. Human approval gate (must resolve before Phase 4)

The following items require explicit team confirmation (e.g., via comment on Issue [#11](https://github.com/cnf166/HEART_LINK_PHASE_2/issues/11)):

1. **Workload parameters:**
   - **History sizes:** Confirm `S7_HIST = [0, 1000, 10000]` applies across all 200- and 1,000-poller isolated and mixed Issue #11 runs. *(Inherited from `1080aea8` `S7c_list_history`; `S7e_polling` did not use `S7_HIST`. Provisional until confirmed.)*
   - **Pollers & interval:** Confirm `S7_POLLERS = [200, 1000]` and `S7_POLL_S = 2.0` seconds.
2. **Trial duration (unapproved recommendation):**
   - **Recommended:** `WARMUP = 10 s`, `DURATION = 60 s`, `DRAIN = 10 s` (30 full 2-second poll cycles per trial).
   - **Historical alternatives disclosed:** `5 s` warmup / `30 s` measurement (pinned historical S1–S7 notebook `1080aea8`) and `60 s` warmup / `300 s` measurement (active [bench.ipynb](../../../heartlink/benchmark/bench.ipynb)).
   - Do **not** treat `10 s / 60 s / 10 s` as approved until the team confirms one duration for all three strategies.
3. **Architecture scope:**
   - Confirm single-instance only (Redis Pub/Sub and external brokers remain out of scope).
   - Confirm Option C is a new chat SSE prototype (pure `{match_id, message_id}` hints + PostgreSQL `after` catch-up), independent of the existing `match.created` notification stream.
4. **Proposed GitHub issue wording corrections (manual edit by maintainer; do not automate):**
   - **Issue #11 title:** Change `[Experiment] Compare chat polling, cursor polling, and existing SSE` → `[Experiment] Compare chat polling, cursor polling, and chat SSE prototype`.
   - **Issue #12 Context:** Change `"Issue #11 will measure current polling, cursor polling, and existing SSE under isolated and mixed load."` → `"Issue #11 will measure current polling, pure PostgreSQL cursor polling, and a new chat SSE prototype under isolated and mixed load."`

---

## 3. Fixed Kaggle environment and setup

### 3.1 Hardware and runtime pins

| Component | Required fixed setting |
|---|---|
| Host envelope | Kaggle CPU: **4 vCPUs, 32 GB RAM** (app, PostgreSQL 16, and load generators colocated) |
| Java | **Java 21** (`JVM_OPTS="-Xms1g -Xmx2g"`) |
| PostgreSQL | **PostgreSQL 16** (`PG_OPTS="-c shared_buffers=512MB -c max_connections=200"`) |
| Hikari / Tomcat | Unchanged Spring Boot 4.1.1 defaults (`HikariCP 7.0.2`), captured at startup by `Issue9Agent` |
| Feature flags | `DB_ADMISSION_ENABLED=false`, `RATE_LIMIT_ENABLED=true`, `CHAT_EXPERIMENT_MODE=disabled\|cursor\|sse` |
| Python driver env | **Python 3.12** with pinned [requirements-issue11.txt](../../../heartlink/benchmark/requirements-issue11.txt) (`aiohttp==3.11.16`), plus `psycopg2-binary` and `psutil` for [issue9_monitor.py](../../../heartlink/benchmark/issue9_monitor.py) |
| Mixed-load driver | `k6 1.0.0` for [measure_issue9_fairness.js](../../../heartlink/benchmark/measure_issue9_fairness.js) |

### 3.2 Build and environment preparation commands

```bash
git clone https://github.com/cnf166/HEART_LINK_PHASE_2.git
cd HEART_LINK_PHASE_2
git checkout experiment/issue-11-chat-delivery-strategies
export ISSUE11_SHA="$(git rev-parse HEAD)"

# 1. Python 3.12 environment (pinned aiohttp runtime + pinned Kaggle monitor deps)
python3 -m venv .venv-issue11
.venv-issue11/bin/pip install --no-cache-dir -r heartlink/benchmark/requirements-issue11.txt
.venv-issue11/bin/pip install --no-cache-dir psycopg2-binary==2.9.10 psutil==7.0.0

# 2. Build application fat JAR and benchmark javaagent (Java 21 required)
cd heartlink
./mvnw -B package -DskipTests
./mvnw -B -f benchmark/instrumentation/pom.xml package -DskipTests

# 3. Optional pipeline sanity check against a DISPOSABLE scratch database ONLY!
# WARNING: ci_smoke_issue11.py uses ddl-auto=create-drop and wipes all tables on start/stop.
# Never target the seeded `heartlink` benchmark database; use a dedicated `heartlink_test` DB.
cd benchmark
SMOKE_DB_PASSWORD=test ../../.venv-issue11/bin/python ci_smoke_issue11.py \
  --app-jar ../target/heartlink-0.0.1-SNAPSHOT.jar \
  --agent-jar instrumentation/target/issue9-benchmark-agent-1.0.0.jar \
  --jdbc-url jdbc:postgresql://127.0.0.1:55432/heartlink_test \
  --db-user postgres
```

---

## 4. Separated execution phases

Complete Phases 1–3 in order and verify every prerequisite before starting Phase 4.

### Phase 1 — Historical evidence recovery

Audit existing artifacts before rerunning historical controls (see [issue-9-measurement-runbook.md](issue-9-measurement-runbook.md) §1):

- **Already audited and disqualified as Issue #9 S6 `C = 32` anchor evidence:**
  - PR #23 (`results_6703b4fe7c33-ykyc4cow.zip`): `QUICK` smoke test against `6703b4f`.
  - PR #24 (`benchmark-comparison.csv`, `benchmark-runs.csv`): summary CSVs on `b7fd0cb` and `6703b4f`, not raw per-run S6 count bundles for Issue #9's pinned `04417353469a4a4f837cbcb948d962204be9c972`.
  - PR #25: local 3,000-user host, non-Kaggle envelope.
- **Required action:** Check any off-repo Kaggle archives for 3 raw independent `QUICK=False` unchanged historical S6 `C = 32` bundles run against `04417353469a4a4f837cbcb948d962204be9c972` using notebook `1080aea8722c4a0d8efeedb9fc90ac4e31c73f6d`. Record a recovery log stating what was recovered vs. missing. If absent, proceed to Phase 2.

### Phase 2 — S6 `C = 32` anchor runs

Run 3 independent unchanged historical S6 `C = 32` trials (`QUICK=False`) on the fixed Kaggle 4-vCPU / 32-GB environment using the pinned historical notebook commit `1080aea8722c4a0d8efeedb9fc90ac4e31c73f6d` against `04417353469a4a4f837cbcb948d962204be9c972`:

1. Retain the immutable raw Kaggle results ZIP bundle (`env.json` + `raw_S6_mixed_sessions_32.csv.gz`) for each of the 3 trials.
2. Materialize and validate `s6-anchor-c32.json` via [issue9_anchor.py](../../../heartlink/benchmark/issue9_anchor.py):

```bash
cat > /kaggle/working/s6-anchor-c32-source.json <<'JSON'
{
  "application_sha": "04417353469a4a4f837cbcb948d962204be9c972",
  "notebook_revision": "1080aea8722c4a0d8efeedb9fc90ac4e31c73f6d",
  "concurrency": 32,
  "trials": [
    {"trial_id": "s6-32-t1", "raw_bundle": "/kaggle/working/anchors/results_t1.zip"},
    {"trial_id": "s6-32-t2", "raw_bundle": "/kaggle/working/anchors/results_t2.zip"},
    {"trial_id": "s6-32-t3", "raw_bundle": "/kaggle/working/anchors/results_t3.zip"}
  ]
}
JSON

cd heartlink/benchmark
../../.venv-issue11/bin/python issue9_anchor.py \
  /kaggle/working/s6-anchor-c32-source.json \
  /kaggle/working/s6-anchor-c32.json
```

### Phase 3 — Paired instrumentation overhead comparison

Before interpreting any Issue #11 measurements, run a short paired comparison on Kaggle using identical commit SHAs, dataset, seed (`42`), and workload:

1. **Uninstrumented run:** Start `heartlink-0.0.1-SNAPSHOT.jar` **without** `-javaagent` and run `run_async_chat_workload` directly (no `Issue9Monitor`, no `capture_pg_stat_snapshot`) against `CHAT_EXPERIMENT_MODE=sse` (`200` chats, `H=1000`, `10 s` warmup / `30 s` measurement).
2. **Full-stack instrumented run:** Start the exact same JAR **with** `-javaagent:.../issue9-benchmark-agent-1.0.0.jar` and execute the identical plan through `run_issue11_trial(...)` (which runs `Issue9Monitor`, `capture_pg_stat_snapshot`, Hikari `MetricsTrackerFactory`, and `chat_hint_emit` observation).

```bash
# Uninstrumented side (app started WITHOUT -javaagent):
cd heartlink/benchmark
../../.venv-issue11/bin/python - <<'PY'
import asyncio, json
from pathlib import Path
from issue11_workload import build_issue11_plan
from issue11_chat_driver import run_async_chat_workload

seed_doc = json.loads(Path("/kaggle/working/seed-preflight.json").read_text(encoding="utf-8"))
plan = build_issue11_plan(strategy="sse", run_family="isolated_active", pollers=200,
                          history_size=1000, application_sha=seed_doc["application_sha"],
                          warmup_s=10, duration_s=30, drain_s=10, seed=42)
out = asyncio.run(run_async_chat_workload(base_url=seed_doc["base_url"], plan=plan,
                                          matches=seed_doc["chat_matches"], tokens=seed_doc["tokens"]))
Path("/kaggle/working/overhead-uninstrumented.json").write_text(json.dumps(out, indent=2, default=str))
PY

# Instrumented side (app restarted WITH -javaagent; same seed_doc & plan via run_issue11_trial):
# Compare visibility p50/p95/p99, request throughput, process/host CPU cores, RSS, and sampler missed deadlines.
```

Report measured delta in request latency, database latency, CPU cores, RSS, connection usage, sampler missed-deadline counts, and generator lag. Do **not** invent an overhead pass/fail threshold; state how perturbation affects interpretation.

### Phase 4 — Full Issue #11 three-strategy matrix

Execute **only after** team confirmation (§2), Phase 2 (`s6-anchor-c32.json`), and Phase 3 (overhead report) are complete.

#### Strategy launch template (identical across A, B, C except `CHAT_EXPERIMENT_MODE`)

| Strategy | `CHAT_EXPERIMENT_MODE` | Chat read endpoint exercised | SSE endpoint |
|---|---|---|---|
| **A (`baseline`)** | `disabled` | `GET /api/v1/matches/{matchId}/messages?limit=20` | None (`404`) |
| **B (`cursor`)** | `cursor` | `GET /api/v1/experimental/matches/{matchId}/messages?after=<id>&limit=50` | None (`404`) |
| **C (`sse`)** | `sse` | `GET /api/v1/experimental/matches/{matchId}/messages?after=<id>&limit=50` (on hint + reconnect) | `GET /api/v1/experimental/chat/stream` |

```bash
# Start application for one trial (replace STRATEGY_MODE with disabled | cursor | sse)
export HL_ISSUE9_HIKARI_OUTPUT="$TRIAL_DIR/hikari-metrics.jsonl"
export HL_ISSUE9_RUNTIME_OUTPUT="$TRIAL_DIR/runtime-settings.jsonl"
export HL_ISSUE9_SSE_EMIT_OUTPUT="$TRIAL_DIR/notification-emits.jsonl"
export CHAT_EXPERIMENT_MODE="$STRATEGY_MODE"
export DB_ADMISSION_ENABLED=false
export RATE_LIMIT_ENABLED=true
export JWT_SECRET="heartlink-bench-secret-0123456789abcdef"

java -javaagent:heartlink/benchmark/instrumentation/target/issue9-benchmark-agent-1.0.0.jar \
  -Xms1g -Xmx2g \
  -jar heartlink/target/heartlink-0.0.1-SNAPSHOT.jar \
  --server.port=8080 \
  --spring.datasource.url=jdbc:postgresql://127.0.0.1:5433/heartlink \
  --spring.datasource.username=postgres \
  --spring.datasource.password=123456
```

#### Matrix generation and single-trial execution

- **Matrix scope (174 chat trials + 3 unchanged S6 `C = 32` no-chat controls):**
  - `isolated_idle`: 3 strategies × `{200, 1000}` pollers × `{0, 1000, 10000}` history × 3 trials = **54 trials** (`0` sends/s).
  - `isolated_active`: 3 strategies × `{200, 1000}` pollers × `{0, 1000, 10000}` history × 3 trials = **54 trials** (`20` spread sends/s).
  - `mixed`: 3 strategies × `{200, 1000}` pollers × `{0, 1000, 10000}` history × 3 trials = **54 trials** (`20` spread sends/s + S6 `C = 32` recommendations/swipes/matches).
  - `reconnect_churn`: `sse` × `{200, 1000}` pollers × `{1000, 10000}` history × 3 trials = **12 trials** (`10%` rotating disconnect every `10 s` while `20` sends/s continue).
- Re-seed clean fixtures before **every** trial (`50,000` users, `P` distinct active matches, `H` deterministic messages/match, `SEED=42`, `ANALYZE`), then invoke `build_issue11_matrix(...)` from [issue11_workload.py](../../../heartlink/benchmark/issue11_workload.py) and `run_issue11_trial(...)` from [issue11_run.py](../../../heartlink/benchmark/issue11_run.py) using the team-confirmed `warmup_s` / `duration_s` / `drain_s`:

```bash
# Materialize the full 174-trial matrix manifest (after team confirms warmup_s / duration_s):
cd heartlink/benchmark
../../.venv-issue11/bin/python - <<'PY'
import json, os
from pathlib import Path
from issue11_workload import build_issue11_matrix

anchor = json.loads(Path("/kaggle/working/s6-anchor-c32.json").read_text(encoding="utf-8"))
matrix = build_issue11_matrix(
    s6_anchor=anchor,
    application_sha=os.environ["ISSUE11_SHA"],
    trials=3,
    warmup_s=10,   # replace with team-confirmed value
    duration_s=60, # replace with team-confirmed value
    drain_s=10,
    seed=42,
)
Path("/kaggle/working/issue11-matrix.json").write_text(json.dumps(matrix, indent=2) + "\n", encoding="utf-8")
print("Matrix trials planned:", matrix["summary"])
PY

# Execute one trial after clean DB seed and app startup in matching CHAT_EXPERIMENT_MODE:
# seed_doc requires keys: base_url, chat_matches ([{match_id, sender_id, recipient_id, initial_last_seen_id}]),
# tokens ({str(uid): jwt}), and s6_seed (for mixed runs, matching measure_issue9_fairness.js schema).
../../.venv-issue11/bin/python - <<'PY'
import json, os, psycopg2
from pathlib import Path
from issue11_run import run_issue11_trial

plan = json.loads(Path(os.environ["TRIAL_PLAN_JSON"]).read_text(encoding="utf-8"))
seed_doc = json.loads(Path(os.environ["TRIAL_SEED_JSON"]).read_text(encoding="utf-8"))
dsn = "host=127.0.0.1 port=5433 dbname=heartlink user=postgres password=123456"

def query_db(sql, params=None, fetch=False):
    with psycopg2.connect(dsn) as conn, conn.cursor() as cur:
        cur.execute(sql, params)
        return cur.fetchall() if fetch else None

run_issue11_trial(
    plan=plan,
    seed_doc=seed_doc,
    work=Path(os.environ["TRIAL_DIR"]),
    repository_root=Path("/kaggle/working/HEART_LINK_PHASE_2"),
    dsn=dsn,
    app_pid=int(os.environ["APP_PID"]),
    postgres_pid=int(os.environ["PG_PID"]),
    query_db=query_db,
    rate_limit_enabled=True,
)
PY
```

---

## 5. Required metadata, raw artifacts, and correctness audits

### 5.1 Required per-trial bundle contents

Every trial directory (`$TRIAL_DIR`) must retain:

- `workload-plan.json`: exact plan including `strategy`, `chat_experiment_mode`, `run_family`, `pollers`, `poll_interval_s`, `history_size`, `history_sizes_provenance`, `seed`, `warmup_s`, `duration_s`, `drain_s`, and `application_sha`.
- `issue11-run-summary.json`: `metadata` (`application_sha`, `benchmark_driver_sha`, `rate_limit_enabled`, `effective_pool`, `tomcat`), `db_read_tiers` (Tiers 1–4), `idle_db_read_evaluation`, `driver` (`stats`, `chat_request_accounting`, `visibility`, `stage_latencies_ms`, `reconciliation`), `durable_db_audit`, and `s6_mixed_summary` (for mixed runs).
- `sampler-metrics.jsonl`: 250 ms `pg_stat_activity`, 1 s `pg_locks` + process/host/cgroup CPU/RSS, missed-deadline and sampler-error summary.
- `hikari-metrics.jsonl`: nanosecond acquisition percentiles/histograms, timeouts, and active/idle/total/pending gauges.
- `runtime-settings.jsonl`: startup Hikari `7.0.2` effective settings and Tomcat `max_threads`, `max_connections`, `accept_count`.
- `notification-emits.jsonl`: `Issue9Agent` server-side `chat_hint_emit` (and `notification_emit`) timestamps and success/failure records.
- `s6-k6-summary.json`, `s6-k6.stdout.txt`, `s6-k6.stderr.txt` (mixed runs), and `app.log`.

### 5.2 Zero-tolerance correctness audits

Every trial is invalidated if **any** check fails:

1. `durable_db_audit.missing_messages == 0`
2. `durable_db_audit.duplicate_visible_messages == 0`
3. `durable_db_audit.unknown_visible_messages == 0`
4. `driver.stats.sse_forbidden_content_frames == 0`
5. `driver.stats.send_429_count == 0` and `driver.stats.poll_429_count == 0`
6. PostgreSQL `pg_stat_database.deadlocks` delta `== 0`
7. Application error/timeout rate `< 0.1%` (over offered requests, with dropped/failed requests explicitly reported)

### 5.3 Threshold evaluation and result validation commands

Evaluate targets strictly without redefining denominators:

- **Message visibility p95:** `≤ 2,000 ms` (`driver.visibility.p95_ms`).
- **Idle DB reads:** `≤ 100 reads/s per 1,000 chats`, evaluated conservatively against **both** Tier 1 (`logical_poll_reads_per_1000_chats_per_s`) and Tier 2 (`sql_select_executions_per_1000_chats_per_s`). Zero returned message rows or zero physical disk reads do **not** satisfy this target.
- **Borderline rule:** Compute median and `[min–max]` range across the 3 independent trials per cell using `summarize_trials(...)` in [issue11_metrics.py](../../../heartlink/benchmark/issue11_metrics.py). Any metric whose median is within 5% of a threshold or whose `[min, max]` range crosses a threshold must be rerun and reported separately.

```bash
# Audit all completed trial bundles in $RESULTS_ROOT before writing the comparison report
cd heartlink/benchmark
../../.venv-issue11/bin/python - <<'PY'
import json
from pathlib import Path
from issue11_metrics import summarize_trials

root = Path("/kaggle/working/issue11-results")
summaries = sorted(root.glob("**/issue11-run-summary.json"))
assert summaries, f"No trial bundles found under {root}"

failures = []
grouped_vis = {}
grouped_idle_t1 = {}
grouped_idle_t2 = {}

for path in summaries:
    data = json.loads(path.read_text(encoding="utf-8"))
    meta = data["metadata"]
    plan = meta["plan"]
    audit = data["durable_db_audit"]
    stats = data["driver"]["stats"]
    key = (plan["run_family"], plan["strategy"], plan["pollers"], plan["history_size"])

    if not meta.get("application_sha") or not meta.get("benchmark_driver_sha"):
        failures.append((str(path), "missing SHA provenance"))
    if not audit.get("correctness_passed"):
        failures.append((str(path), f"correctness audit failed: {audit}"))
    if stats.get("sse_forbidden_content_frames", 0) != 0:
        failures.append((str(path), "forbidden content in SSE frame"))
    if stats.get("send_429_count", 0) or stats.get("poll_429_count", 0):
        failures.append((str(path), "unexpected HTTP 429 responses"))
    if data["db_read_tiers"].get("deadlocks_delta", 0) != 0:
        failures.append((str(path), f"deadlocks detected: {data['db_read_tiers']['deadlocks_delta']}"))
    for op_name, acct in data["driver"].get("chat_request_accounting", {}).items():
        if acct.get("application_error_timeout_rate", 0.0) >= 0.001:
            failures.append((str(path), f"{op_name} error/timeout rate >= 0.1%: {acct['application_error_timeout_rate']}"))

    p95 = data["driver"]["visibility"].get("p95_ms")
    if p95 is not None:
        grouped_vis.setdefault(key, []).append(p95)
    idle = data.get("idle_db_read_evaluation")
    if idle is not None:
        grouped_idle_t1.setdefault(key, []).append(idle["logical_poll_reads_per_1000_chats_per_s"])
        grouped_idle_t2.setdefault(key, []).append(idle["sql_select_executions_per_1000_chats_per_s"])

print(f"Audited {len(summaries)} bundles; correctness/provenance failures: {len(failures)}")
for f in failures:
    print("  FAIL:", f)
for key, vals in sorted(grouped_vis.items()):
    print("VISIBILITY p95 (ms)", key, summarize_trials(vals, threshold=2000.0))
for key, vals in sorted(grouped_idle_t1.items()):
    print("IDLE TIER1 (polls/s/1k)", key, summarize_trials(vals, threshold=100.0))
    print("IDLE TIER2 (SQL/s/1k)", key, summarize_trials(grouped_idle_t2[key], threshold=100.0))
if failures:
    raise SystemExit(1)
PY
```

Production strategy selection and its ADR remain deferred to Issue [#12](https://github.com/cnf166/HEART_LINK_PHASE_2/issues/12) until the completed Kaggle evidence and audits are published.
