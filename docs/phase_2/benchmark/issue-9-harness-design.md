# Issue #9 — Benchmark Harness Technical Design

Status: **Approved design reference. Harness implementation is authorized by the current task; benchmark execution remains unapproved.**

This design implements the approved measurement methodology in [the Issue #9 runbook](issue-9-measurement-runbook.md). It keeps benchmark extensions separate from application behavior and preserves the historical S1–S7 controls.

## 1. Design goals and constraints

- Compare isolated and mixed workloads at the same per-operation offered rates, using an open-model driver.
- Keep the historical S1–S7 notebook at `1080aea8722c4a0d8efeedb9fc90ac4e31c73f6d` unchanged. It is a historical control source, not the active harness.
- Keep the current application pinned at `04417353469a4a4f837cbcb948d962204be9c972` for all Issue #9 baseline trials. This measures the merged `pair_likes` implementation; it does not declare that strategy final. If Issue #26 changes the swipe implementation, rerun the affected fairness comparison using a new, explicitly recorded application SHA.
- Keep `measure_simulated_traffic.js` and the existing S6 control unchanged. Add a separate fairness workload mode and separate benchmark-only instrumentation.
- Do not tune Hikari or Tomcat, change production application behavior, or add a production dependency.
- Treat 10%, 25%, and 50% chat shares as synthetic sensitivity cases. The 50% case is a stress scenario, not a production estimate.

## 2. Current architecture and gaps

### 2.1 Active benchmark

`heartlink/benchmark/issue9_bench.ipynb` owns environment setup, application checkout, dataset preparation, workload orchestration, result collection, and reporting. It currently drives `measure_simulated_traffic.js`, which models multiple recurring operations per simulated session. It starts notification SSE streams, but does not parse notification events. The current driver does not expose the approved S6 chat-share sweep, matched per-operation rates, or a complete scheduled/started/dropped request lifecycle.

The checkout test at `heartlink/benchmark/test_benchmark_checkout.py` points to `heartlink_kaggle_bench.ipynb`, which is absent from the active benchmark directory. It therefore tests the wrong active source. The repaired test should target the active checkout helper in `issue9_bench.ipynb`; a separate historical-integrity check should load the notebook blob directly from the pinned historical commit. It must not copy that notebook into the active tree or relabel the current workload as historical S1–S7.

### 2.2 Historical S6 anchor

At the historical notebook revision, each S6 session requests recommendations, swipes up to the first five returned items, then requests matches with probability 0.2. The swipe count depends on the recommendation page; session-plan slots are not HTTP operation shares. S6 uses a 0.4 like probability and concurrency cases 8, 32, and 64. Derive HTTP operation proportions only from observed per-operation request counts in unchanged S6 runs and their measurement interval. Do not substitute the per-session plan probabilities or the nominal five-swipe cap for HTTP operation shares. Those measured rates are synthetic anchors, not production traffic estimates.

The historical S6 anchors must be run or recovered before the fairness plan can be materialized. For each concurrency case, use three independent anchor trials and compute each operation's median observed offered rate. Report the range. If the historical raw evidence provides an equivalent per-operation rate with verified provenance, it may be used; otherwise obtain the anchor from the unchanged historical control before the new fairness matrix.

### 2.3 Application behavior and Hikari

The pinned `heartlink/pom.xml` inherits Spring Boot `4.1.1` and includes `spring-boot-starter-data-jpa`; it does not directly specify HikariCP. Spring Boot's SQL reference identifies HikariCP as the preferred pool when available, and the Spring Boot `4.1.1` dependency BOM sets `hikaricp.version` to `7.0.2`. Record the resolved artifact from the pinned dependency graph during implementation/preflight. [Spring Boot SQL reference](https://docs.spring.io/spring-boot/reference/data/sql.html), [Spring Boot dependencies 4.1.1](https://central.sonatype.com/artifact/org.springframework.boot/spring-boot-dependencies/4.1.1).

The application source does not set Hikari or Tomcat pool values. The benchmark must capture effective runtime values at startup; it must not assume that historical defaults are still effective. Hikari acquisition latency must come from a real acquisition timer. JMX gauges alone only describe pool state.

### 2.4 Notifications

Swipe/match transactions write notification records. After commit, the notification stream publishes events to connected SSE clients with notification identifiers. The current load driver tracks stream establishment, not event receipt. The fairness design treats notification creation and SSE delivery as outcomes of swipe/match traffic, not independent S6 HTTP operation classes.

## 3. Component boundaries and data flow

```mermaid
flowchart LR
  H[issue9_bench.ipynb orchestration] --> A[Historical S6 anchor]
  A --> P[issue9_workload.py planner]
  P --> J[plan.json + run metadata]
  J --> K[measure_issue9_fairness.js]
  K -->|HTTP operation classes| App[Application at pinned SHA]
  App --> DB[(PostgreSQL)]
  App -->|notification SSE| C[SSE receiver]
  App -->|benchmark-only observations| I[Hikari and event probes]
  DB --> M[issue9_monitor.py]
  App --> M
  K --> R[Raw per-run bundle]
  C --> R
  I --> R
  M --> R
  R --> S[summary and acceptance evaluation]
```

The planner owns exact proportions, deterministic operation counts, and provenance. The k6 adapter owns HTTP execution and request accounting. The monitor owns out-of-pool PostgreSQL and host/process sampling. Benchmark-only Java instrumentation owns Hikari acquisition observations and server-side event-emission observations. The SSE receiver owns client-side event receipts. Notebook orchestration composes these components and stores the raw bundle. Keep these responsibilities explicit so a workload arithmetic change cannot alter request execution or application logic.

## 4. Workload planning and schedule

### 4.1 Anchor-derived proportions

For each unchanged S6 concurrency anchor `C ∈ {8, 32, 64}`, compute the median per-second rates across three independent runs for recommendation, swipe, and match-list requests. Let those medians be `r_rec,C`, `r_swipe,C`, and `r_match,C`; let `R_C` be their sum. Define `p_i,C = r_i,C / R_C` for each non-chat operation. Fail planning if any required anchor rate is absent, zero, or lacks pin/run provenance; do not estimate from S6 session slots or a five-swipe cap.

For each chat share `c ∈ {0.10, 0.25, 0.50}`, preserve total operation rate `R_C` and set:

| Operation | Target share of total |
|---|---:|
| Chat read | `0.80 × c` |
| Message send | `0.20 × c` |
| Recommendation | `(1 − c) × p_rec,C` |
| Swipe | `(1 − c) × p_swipe,C` |
| Match-list read | `(1 − c) × p_match,C` |

Thus the 10% case allocates 8% to reads and 2% to sends; the 25% case 20% and 5%; the 50% stress case 40% and 10%. The residual 90%, 75%, and 50% retains the anchor's non-chat proportions.

### 4.2 Integer counts and matching

Choose one fixed measurement duration `D` and a total planned request count `N_C` per anchor such that each configured chat share and the 80/20 split are exactly representable (use `N_C` divisible by 100). Allocate the residual counts among recommendation, swipe, and match-list operations using deterministic largest-remainder apportionment over `p_i,C`. Store desired fractional counts, integer counts, rounding residuals, and resulting configured proportions in metadata.

For each `(C, c)` pair, the planner emits one target count/rate per operation. The isolated run for operation `i` and the corresponding mixed run must both use exactly that target count and rate. Use the same seeded arrival plan for each paired isolated/mixed trial where the executor permits; at minimum use the same deterministic per-operation arrival schedule, dataset, user assignment, seed, warmup, duration, and application/database settings. Record actual rates and proportions separately from configured values.

There are 3 concurrency anchors × 3 chat shares. Each configuration has five operation classes (recommendations, swipes, chat reads, sends, match-list reads), five isolated trials per independent trial set plus one mixed trial, and three independent trials. This is 162 fairness runs, plus the nine S6 anchor runs and the short instrumentation sanity comparison. The operator may recover valid historical anchor evidence instead of repeating an anchor, but must retain its raw evidence and provenance.

### 4.3 Open-model scheduling and accounting

Use one k6 `constant-arrival-rate` scenario per operation class, configured from the planner's integer rate and duration. This executor is documented as open-model and starts iterations independently of system response; it also requires sufficient VUs to sustain the configured arrival rate. Its `dropped_iterations` counter reports iterations not started because VUs were unavailable. [k6 constant-arrival-rate executor](https://grafana.com/docs/k6/latest/using-k6/scenarios/executors/constant-arrival-rate/), [k6 built-in metrics](https://grafana.com/docs/k6/latest/using-k6/metrics/reference/).

Each operation invocation gets a stable run-local sequence ID and records:

1. `scheduled`: target arrival slots generated by the planner.
2. `started` / HTTP `offered`: a VU begins the operation and issues the HTTP request.
3. `completed`: an HTTP response was received, including non-success responses.
4. `rejected`: a completed response has an application rejection/error status; this is a subset of completed.
5. `timed_out`: request timeout or transport failure classified as timeout.
6. `failed`: other transport/protocol failure.
7. `dropped`: a scheduled iteration never started, including k6 dropped iterations and any start-lag policy drops.
8. `in_flight_at_end`: request started but not terminal by the end of the drain window.

Check conservation: `scheduled = started + dropped`; after drain, `started = completed + timed_out + failed + in_flight_at_end`. Rejected is a separately reported subset of completed. Include both (a) application error/timeout rate over started HTTP offers and (b) end-to-end unsuccessful-or-unstarted share over scheduled arrivals, with dropped requests visible. This prevents a saturated generator from appearing healthy by lowering actual load. Report offered, started, completed, and achieved rates separately. No rate comparison is valid if configured rate is not sustained; report the run as generator-limited and do not treat completed throughput as the offered rate.

The k6 executor uses asynchronous availability to maintain an arrival rate, but VU exhaustion can still drop work. Preallocate VUs from measured baseline latency and set a predeclared `maxVUs` within the fixed Kaggle resource envelope. If generator CPU or memory saturates, or drops occur, retain those results as evidence of generator limitation and do not silently increase hardware. Validate that each scenario's total iterations matches planned count within the executor's documented start semantics before full runs.

### 4.4 Request semantics and dataset

Create a benchmark dataset with authenticated users, existing mutual matches, and messages so chat reads and sends exercise the intended routes. Fix match/user assignment and seed it for paired runs. Use unique, deterministic swipe pairs so the intended repeat/duplicate semantics do not dominate the fairness result; preserve the historical S6 swipe action probability/configuration from the pinned notebook. Message bodies and request IDs must be deterministic per trial but unique per send. Do not unmatch or mutate setup data during a comparison unless the historical workload requires it. Capture exact routes, query parameters, payload classes, authorization, and accepted statuses in the plan metadata.

Notifications are not an operation class in the five-class fairness proportions. They remain swipe/match outcomes and are reconciled separately.

## 5. Metrics and monitoring design

### 5.1 Operation metrics

For every operation class and run: configured/actual scheduled, started/offered, completed, rejected, timed out, failed, dropped, in-flight; offered and achieved rate; latency p50/p95/p99; throughput; status distribution; generator scheduling lag; and VU usage. k6's `http_req_duration` is end-to-end HTTP request duration, not server-only database time. Keep its percentiles separate from Hikari acquisition time.

For each matched operation calculate:

`cross_workload_increase_pct = ((mixed_p95 - isolated_p95) / isolated_p95) * 100`

Report three independent trial values, median, and range. Rerun borderline results if a median is within 5% of a threshold or a run range crosses a threshold. The steady-state targets remain cross-workload p95 increase ≤20%, Hikari acquisition p95 ≤50 ms, and errors/timeouts <0.1%. Missing or unreliable acquisition timing is unavailable and cannot pass the target.

### 5.2 Hikari instrumentation

At startup, capture the actual HikariCP version, effective settings, JMX registration state, and the identifiers of the application datasource and monitoring datasource. JMX gauges may collect active, idle, total, and pending. They do not supply acquisition latency percentiles.

Use a benchmark-only adapter implementing the pinned Hikari `MetricsTrackerFactory`/`IMetricsTracker` API to record each successful acquisition duration and timeout. Store a real nanosecond timing histogram or raw bounded samples with sample count and p50/p95/p99. Validate the exact factory callback contract against HikariCP `7.0.2` before implementation. Do not infer acquisition time from HTTP latency, SQL time, or gauge samples. Keep the adapter outside `heartlink/src/main`, do not add it to the production artifact, and do not modify acquisition behavior. If the adapter cannot be attached before datasource initialization while preserving effective pool settings, stop and resolve that integration seam rather than patching production behavior.

Apply identical instrumentation to every isolated and mixed run. Record JMX sample timestamps and any measurement loss. The monitoring connection must be separate from the application Hikari pool and read-only.

### 5.3 PostgreSQL and resource monitor

Implement an independent monitor with:

- 250 ms lightweight `pg_stat_activity` snapshots: active/idle counts, sessions waiting on events, Lock waits, wait-event type/name, session counts over time, and longest observed lock-wait duration.
- Detailed `pg_locks` plus `pg_blocking_pids()` at most once per second or conditionally after a detected lock wait, recording lock type/mode, waiter and blocker PIDs/relationships where available.
- One-second PostgreSQL process and JVM process CPU/RSS; host CPU and memory; cgroup/container metrics where available.
- A dedicated read-only/autocommit monitoring connection outside Hikari; no SQL text or request payloads.
- Monotonic elapsed timestamps, intended and actual sample timestamps, query durations, missed samples, errors, and sampler CPU/resource use.

The 250 ms activity sampler is a snapshot, so shorter waits may be missed. Do not imply cumulative PostgreSQL statistics refresh at the sampling interval. Keep process metrics distinct from host metrics because the load generator, app, and PostgreSQL share the Kaggle machine.

### 5.4 Instrumentation perturbation

Before interpreting the main baseline, perform a short paired instrumented/uninstrumented sanity comparison under the same workload and environment. The instrumented side must include the complete stack: Hikari acquisition instrumentation; PostgreSQL activity and detailed-lock sampling; JVM/process/host/cgroup CPU and memory sampling; and server/client notification probes if enabled. Compare request latency, database latency, CPU, memory, connection usage, sampler cadence, and generator lag. Report measured perturbation and its potential effect; no numeric overhead acceptance threshold is defined.

## 6. Notification measurement

Use `notification_id` as the correlation key. Keep three stages distinct:

1. **Record written:** query committed notification IDs after the run and associate with persisted `created_at`; optionally record a benchmark-only after-commit observation. A pre-commit timestamp must not be presented as commit time.
2. **Server emitted:** a benchmark-only observer records the notification ID and timestamp only after the SSE send call returns successfully; record attempted-but-failed sends separately. A successful server call is not proof that a client received the event.
3. **Client received:** a dedicated streaming SSE receiver parses event `id` and `data.notification_id`, and records receipt time and receiver identity. It must handle reconnects, duplicate IDs, missing IDs, and malformed events explicitly.

Report records written, emit attempts, successful emits, client receipts, unique receipts, duplicates, and eligible emitted events with no receipt during the observation window. Calculate client delivery success as unique client-received events divided by successful server-emitted events eligible for observation. Report record-to-emit, emit-to-receipt, and record-to-receipt latency only where clocks/IDs support it. Use synchronized UTC timestamps for cross-process correlation and monotonic clocks for durations within a process; document clock alignment. Neither held SSE connections nor `GET /notifications` counts count as delivery evidence. The receiver is a measurement client and does not create a new S6 request share.

The least invasive way to observe successful server sends is not established by current benchmark code. First inspect whether the benchmark can attach an observer around the existing notification stream without changing app behavior or packaging production code. If not, use a benchmark-only instrumentation adapter/agent that records the existing send call, and verify it changes no business outcomes. Do not add a production callback or delivery guarantee as part of this task.

## 7. Overload/recovery run

Treat recovery as a distinct experiment from steady-state fairness. For each selected mixed configuration, offer 2× each nominal operation rate for 30 seconds, then nominal rates for 120 seconds. Preserve per-operation proportions. Compare one-second windows after the burst against the pre-burst steady-state p95 for each relevant operation. Recovery requires all relevant p95 values to be within 10% of their pre-burst baselines for three consecutive one-second windows, Hikari pending connections equal to zero, and error/timeout rate below 0.1%. Report recovery time and all window-level data. Failure to meet every condition within the 120-second period is a recovery miss.

## 8. File-level implementation plan

No files in this section are created or changed by this design task.

| Path | Planned responsibility |
|---|---|
| `heartlink/benchmark/issue9_bench.ipynb` | Orchestrate historical anchor recovery/run, prepare dataset, invoke planner and driver, run monitoring, collect immutable run bundles, calculate summaries. Keep current session workload path unchanged. |
| `heartlink/benchmark/issue9_workload.py` | Pure planner: validate anchor evidence; derive rates and proportions; deterministic integer apportionment; emit JSON configuration and metadata. No HTTP or database access. |
| `heartlink/benchmark/measure_issue9_fairness.js` | k6 open-model adapter with per-operation scenarios, stable request IDs, request lifecycle accounting, operation-specific latency/status metrics, and optional secondarily labeled concurrency control. Do not edit `measure_simulated_traffic.js`. |
| `heartlink/benchmark/issue9_monitor.py` | Independent read-only PostgreSQL/process/host sampler with stated intervals, monotonic timing, missed-sample/error reporting, and structured output. |
| `heartlink/benchmark/instrumentation/` | Benchmark-only Hikari acquisition tracker and notification server-emission probe, pinned to the resolved Hikari API; excluded from production app build and dependencies. Exact build/attachment mechanism is a preflight decision. |
| `heartlink/benchmark/receive_issue9_sse.py` | Dedicated SSE consumer that records event identifiers, receipt timestamps, reconnects, duplicate/missing events, and receiver identity outside the HTTP operation share. |
| `heartlink/benchmark/test_benchmark_checkout.py` | Exercise the active notebook's checkout helper and exact SHA provenance; separately verify the historical notebook by reading its blob at the historical commit. |
| `heartlink/benchmark/test_issue9_workload.py` | Unit tests for shares, deterministic apportionment, anchor provenance validation, planned counts/rates, and equality of paired isolated/mixed rates. |
| `heartlink/benchmark/test_issue9_metrics.py` | Test request accounting invariants, dropped/timeout/rejection classification, metadata completeness, and notification stage reconciliation. |
| `docs/phase_2/benchmark/issue-9-measurement-runbook.md` | Remains the approved measurement contract; update only if implementation reveals a real, approved methodology change. |

The current checkout test should not be repaired by pointing it at a copied historical notebook. It should test the active checkout code path, while historical source identity is checked against the exact immutable commit. Automated workload tests should run without Kaggle or a full benchmark.

## 9. Test strategy

Automated tests required before the full experiment:

1. **Historical integrity:** read the notebook at commit `1080aea8722c4a0d8efeedb9fc90ac4e31c73f6d`; assert it remains unchanged and that S1–S7 source/pin references are exact.
2. **Checkout provenance:** active benchmark checkout resolves the exact application SHA, rejects branches/short SHAs/unresolved pins as currently intended, and records application and benchmark-driver refs separately.
3. **Arithmetic:** verify 10/25/50% shares, 80/20 read/send split, residual S6 proportions, deterministic largest-remainder behavior, and count conservation.
4. **Pair matching:** for each planner output, isolated target rates/counts equal the corresponding mixed rates/counts for each operation.
5. **Lifecycle accounting:** planned arrivals reconcile with starts/drops; starts reconcile with terminal outcomes/in-flight; rejected responses remain a completed subset; overload/drop scenarios cannot disappear from failure reporting.
6. **Metadata:** reject plans missing anchor runs, resolved app SHA, benchmark-driver SHA, seed, dataset, duration, settings, monitor intervals, or operation configuration.
7. **Hikari adapter:** against the pinned API, verify true acquisition timing samples and timeout events are recorded, quantiles use those timings, and gauges are read independently. Test no pool-setting mutation.
8. **Monitor:** validate interval, monotonic elapsed-time calculation, query execution timing, sample gaps/errors, and lock details only on the approved cadence; use a controlled test database if integration coverage is needed.
9. **SSE reconciliation:** test record/emission/receipt joins by identifier, failed sends, unknown IDs, duplicates, reconnects, and events received after the measurement interval.
10. **No regression to controls:** assert the existing simulated traffic driver and historical S1–S7 file contents are unchanged by the Issue #9 extension.

The short overhead comparison and full benchmark runs are experiments, not unit tests, and remain gated by the runbook. No tests or experiments were run while writing this design.

## 10. Run artifacts and report

Each run bundle should contain:

- `metadata.json`: phase/configuration/trial, app SHA, benchmark-driver SHA, historical notebook SHA when applicable, Hikari version and evidence source, Kaggle and software versions, effective Hikari/Tomcat/JVM/PostgreSQL settings, dataset/seed, warmup/duration/drain, anchor rates, target and actual proportions/rates, instrumentation versions/configuration.
- `operation-metrics.jsonl`: per-operation scheduled/start/terminal counts, latency samples or histograms, status breakdown, offered and achieved rate, scheduling lag, VU usage.
- `hikari-metrics.jsonl`: acquisition samples/histogram and timeouts plus active/idle/total/pending gauges.
- `postgres-activity.jsonl`, `postgres-locks.jsonl`, `resource-metrics.jsonl`: raw sampled measurements, monotonic and UTC timestamps, query durations, missed samples, and errors.
- `notification-records.jsonl`, `notification-emits.jsonl`, `notification-receipts.jsonl`: identifier and stage timestamps; no payloads beyond the synthetic correlation fields.
- `correctness.json`: per-trial database audits, swipe/match invariants, request-accounting invariants, SSE reconciliation, deadlocks, and errors.
- `summary.json` and `report.md`: per-trial values, median/range, threshold result, borderline rerun flags, instrumentation impact, limitations, and any generator-limited runs.

## 11. Risks, trade-offs, and unresolved implementation questions

| Question/risk | Design position | Required resolution before full run |
|---|---|---|
| Historical S6 anchor rates | Use actual per-operation rates from three unchanged control trials per concurrency, or recovered raw evidence with equivalent provenance. | Recover Issue #3 raw bundle(s), identify whether the anchor includes all needed per-op counts, otherwise run only the missing unchanged anchor controls before fairness trials. |
| Open-model driver capacity | k6 constant-arrival-rate is open-model and reports dropped iterations; it may still need many VUs and can be generator-limited. | Calibrate VU allocation in a short non-acceptance preflight; record `dropped_iterations`, schedule lag, and host saturation. Do not alter the fixed Kaggle envelope. |
| Meaning of rate anchor | Historical S6 is closed-loop, so its rate is only an anchor for a synthetic sensitivity extension. | Preserve this qualification in every report; do not call it production traffic. |
| Hikari attachment seam | The app datasource initializes through Spring Boot; benchmark-only tracker must be installed before pool creation with all settings unchanged. | Verify a benchmark-only bootstrap/instrumentation attachment compatible with HikariCP 7.0.2. If it cannot preserve configuration and behavior, stop and report acquisition p95 unavailable. |
| Acquisition histogram overhead | Real timing is required, but measurement itself may perturb a high-rate run. | Compare full-stack instrumented and uninstrumented sanity runs and report measured effect; no invented threshold. |
| Notification server-send probe | Client receipt is measurable, but current driver has no event parser and server send success is not externally visible. | Choose a benchmark-only probe that observes the existing send call without changing application packaging or event behavior; validate against the three-stage counts. |
| Cross-process event timing | App and receiver clocks may differ despite sharing a host. | Record UTC and monotonic times, verify clock offset, and only calculate stage latency when correlation precision is adequate. |
| Workload mutation | Recommendation/swipe/match operations change state; chat sends add rows. | Define and pre-seed independent equivalent data per trial; ensure unique users/pairs/message IDs and run database audits after each trial. |
| Threshold denominator | The approved runbook requires offered requests while also distinguishing dropped work. | Report application error/timeout rate over started HTTP offers and total unsuccessful/unstarted share over planned arrivals, so rate-generator drops are visible and cannot be mistaken for SUT success. |
| Issue #26 may change swipe strategy | The approved app pin contains merged `pair_likes`, while strategy work remains open. | Any later strategy change requires a new application SHA and rerun of affected fairness configurations; never mix SHAs within a three-trial group. |

## 12. Execution gate

Do not execute the full matrix until: historical artifact recovery is complete; missing historical controls are identified; anchor rates have verified provenance; workload planner and active checkout tests pass; exact HikariCP version and tracker API are resolved; acquisition instrumentation is shown to measure actual acquisition durations; the event probe and SSE receiver reconcile identifiers; effective production pool/thread settings are captured without changing them; and the full-stack overhead comparison is reported. Then run the approved three-trial matrix and publish raw artifacts with the summaries.

This document defines harness design only. It does not authorize application changes, Hikari/Tomcat tuning, or performance experiments.
