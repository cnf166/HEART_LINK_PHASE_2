# Issue #9 — Shared-Pool Fairness Measurement Runbook

Status: **Approved methodology; benchmark-only harness implementation is available. Historical evidence recovery, sampler/instrumentation preflight, and experiment execution remain pending.**

This runbook separates recovery of the historical S1–S7 controls from the current Issue #9 mixed-load fairness experiment. It does not authorize application changes, production pool tuning, or benchmark execution.

## 1. Pinned sources and evidence

| Role | Immutable reference | Use |
|---|---|---|
| Current application | `04417353469a4a4f837cbcb948d962204be9c972` | Issue #9 runs. This contains the currently merged `pair_likes` swipe implementation. It is the implementation under measurement, not a claim that Issue #7 selected it as the final strategy. |
| Current benchmark-driver source reference | `fab1f5ea1b6f0833811de35a1b8594f7e3726702` | Provenance reference for the current `bench.ipynb` and `measure_simulated_traffic.js` before Issue #9 benchmark-only changes. Record the actual resulting driver SHA separately for each run. |
| Historical S1–S7 notebook | `1080aea8722c4a0d8efeedb9fc90ac4e31c73f6d` | Faithful reproduction of historical controls only, if required after artifact recovery. Do not replace this with the current simulated-session harness and call it unchanged S1–S7. |
| Phase 1 application | `b7fd0cb593838db99cea2e165a6b9513621dbe6f` | Historical baseline reproduction only. |
| Phase 2 baseline application | `6703b4fe7c33d319a0eb9154033e9719d3e48974` | Historical baseline reproduction only. |

The existing [Issue #3 baseline report](benchmark-baseline-report.md) summarizes three Phase 1 and three Phase 2 runs, including median/range and correctness summaries. It is evidence, but not a substitute for raw per-run bundles or any missing acceptance evidence. First attempt recovery of the original raw outputs referenced by the report and Issue #3. Reproduce only controls whose raw evidence or acceptance requirements cannot be recovered, using the exact historical notebook revision above and the matching historical application commits. Record what was recovered, what remains unavailable, and why any control was reproduced. Do not describe all historical results as missing.

The current branch contains `heartlink/benchmark/bench.ipynb` and `measure_simulated_traffic.js`; it does not contain the historical `heartlink_kaggle_bench.ipynb`. The current harness uses a simulated-session workload and does not expose the approved S6 chat-share sweep or matched-rate fairness comparison. PR #23's earlier S6 chat extension is not present in the active harness and used a different chat-share denominator; PR #25 replaced that benchmark. Verify those PR revisions against their commits when recovering historical behavior. Do not assume the prior extension meets this runbook.

Issue #26 investigates hot-profile contention and alternative swipe locking. If it changes the application swipe strategy after the pinned SHA, rerun the affected Issue #9 fairness comparison against the new exact application SHA; never switch application commits between trials in one comparison.

## 2. Goals and experiment separation

### 2.1 Historical controls

The historical S1–S7 controls answer whether prior benchmark evidence can be recovered or faithfully reproduced. Keep their workload, notebook revision, application revision, and correctness checks intact. They are not the Issue #9 fairness experiment.

### 2.2 Issue #9 steady-state fairness

Measure whether a shared Hikari datasource causes one operation class to suffer added latency or errors when recommendations, swipes, chat reads, message sends, matches, and related outcomes run concurrently. Compare each mixed configuration against isolated runs at the same per-operation offered request rates. The primary comparison is not same-concurrency throughput.

### 2.3 Issue #9 overload recovery

Measure recovery separately from steady-state fairness. For each applicable mixed configuration, raise offered operation rates to 2× nominal for 30 seconds, then return to nominal rates for 120 seconds. The recovery conditions in §8 apply; they do not replace the steady-state thresholds.

## 3. Benchmark-only harness work required before execution

Keep all changes confined to benchmark assets and run artifacts. Do not change application behavior, production dependencies, Hikari settings, Tomcat settings, or the pinned application SHA.

1. Add a configurable chat-share workload to the active driver with chat shares of 10%, 25%, and 50% of total S6 HTTP operations. Within chat operations, allocate 80% to reads and 20% to message sends. Derive the remaining operation proportions from the unchanged original S6 control. Preserve the original S6 control unchanged. The 50% case is an intentional synthetic stress scenario; none of these percentages estimates production traffic.
2. Add matched-rate isolated workloads: for each variant, determine the mixed scenario's offered rate for each operation; run each operation separately at that offered rate; then run all operations together at the same per-operation rates. Use a paced/open-loop generator so latency does not silently lower offered load. Same-concurrency runs may be included only as secondary capacity observations.
3. Record configured and actual operation proportions and rates. Keep offered, started, completed, rejected, timed-out, and otherwise dropped requests distinguishable. Do not equate completed throughput with offered load.
4. Retain per-operation p50, p95, p99, throughput, errors/timeouts, and Hikari acquisition metrics. Record separate immutable application SHA and benchmark-driver SHA in every run bundle.
5. Add automated checkout and workload-configuration tests for benchmark-only changes. Repair the current checkout test's reference to the absent historical notebook by making it target the intended historical artifact or active harness explicitly; do not silently rename or substitute one for the other.
6. Measure notification delivery as described in §7; holding SSE streams open or counting `GET /notifications` requests is not delivery evidence.

## 4. Fixed environment and run controls

- Keep the Kaggle environment fixed at 4 vCPUs / 32 GB RAM, with app, PostgreSQL, and load generator colocated. Record actual allocations and saturation. Add another resource envelope only if results establish CPU-bound behavior and a separate experiment is approved.
- Preserve Java 21, PostgreSQL version, JVM options, PostgreSQL options, dataset, seed, warmup, measurement duration, and all non-chat workload settings across paired isolated and mixed runs. Record each effective value in metadata. Do not infer production traffic from these synthetic workloads.
- Resolve the effective runtime datasource and Hikari settings from the pinned application's dependencies and startup/runtime configuration before the baseline. The current POM inherits Spring Boot `4.1.1` and does not directly pin HikariCP. Record the resolved HikariCP artifact version and how it was obtained before implementing acquisition instrumentation. Do not infer its version from JMX gauges or assume a transitive default without recording evidence.
- Keep the current effective Hikari pool configuration unchanged for the primary baseline. Record maximum pool size, minimum idle, connection timeout, idle timeout, max lifetime, Tomcat thread capacity, and any environment overrides. Do not change any pool or Tomcat setting during the current-pool baseline.
- Run three independent trials for every configuration. Report median and range. Rerun if a median lies within 5% of a threshold or the range crosses a threshold. Every correctness check must pass in every trial.
- Before interpreting results, conduct a short uninstrumented-versus-instrumented sanity comparison covering the complete monitoring stack in §6. Report measured overhead and its possible impact; no overhead pass/fail threshold has been approved.

## 5. Workload matrix

For each chat-share scenario (10%, 25%, 50%):

| Run family | Workload | Offered-rate rule |
|---|---|---|
| Isolated | Recommendations; swipes; chat reads; message sends; matches; notifications only where they are independently requestable | Run each operation separately at its corresponding mixed scenario's per-operation offered rate. Notifications themselves are not assigned an independent share; see §7. |
| Mixed | Concurrent S6 operation mix plus the selected chat share | Use the matched per-operation rates measured/configured for the isolated runs. |
| Secondary (optional) | Same-concurrency isolated/mixed comparison | Label as capacity/scalability evidence only; it cannot replace matched-rate fairness results. |
| Recovery | Applicable mixed configuration at 2× nominal for 30 seconds, then nominal for 120 seconds | Preserve per-operation proportions and rate-control method through the burst and recovery. |

Within each chat share, chat reads are 80% and sends 20% of chat operations. Distribute the remaining operation share according to the original S6 recommendation/swipe proportions (and any other original S6 operation categories where applicable), derived from the unchanged historical S6 control. Capture the derivation and denominator in the harness metadata rather than hard-coding an undocumented approximation.

Keep the original S6 control available and unchanged. Run it as its own control with the same environment and trial policy when needed to anchor the extension. Record configured and actual proportions for every run; actual proportions must use the operation counts observed by the driver and disclose any rate-generator shortfall.

Notifications are outcomes of swipe/match behavior, not an independent offered S6 HTTP operation. SSE event delivery is measured per §7.

## 6. Instrumentation and metric collection

Apply identical instrumentation, sampling intervals, and monitoring connections to every isolated and mixed trial. Exclude monitoring connections from application Hikari metrics. Use monotonic timestamps for elapsed time. Use autocommit or a fresh transaction for each PostgreSQL statistics query. Record actual sample timestamps, query durations, missed samples, sampler errors, and monitoring-resource use. Do not collect SQL text or sensitive request data.

### 6.1 Hikari and application metrics

- Use native Hikari JMX/Micrometer gauges for active, idle, total, and pending connections where available. Gauges do **not** establish acquisition-latency percentiles.
- Collect connection acquisition latency p50/p95/p99 using a genuine acquisition timer/histogram from an appropriate Hikari metrics tracker or lightweight benchmark-only instrumentation. Do not estimate acquisition latency from request latency or pool gauges. Keep instrumentation observational; it must not alter acquisition behavior or business logic, and must not add a production dependency solely for benchmarking.
- Record pool metrics and per-operation request offered/started/completed/rejected/timed-out/dropped counts. Record per-operation p50/p95/p99, throughput, and errors. Preserve enough tags to compare operation classes without unbounded identifiers.

### 6.2 PostgreSQL activity and locks

- Every 250 ms, run lightweight `pg_stat_activity` snapshots for active/idle session counts, active sessions waiting on events, `Lock` waits, wait-event type/name, and longest observed lock-wait duration. Retain session counts over time.
- Inspect detailed `pg_locks` no more than once per second, or conditionally after a sampled lock wait; use `pg_blocking_pids()` to record lock type/mode, waiting PID, and blocker relationships when available. Keep detailed sampling lightweight.
- Treat 250 ms activity polling as snapshots: shorter waits can be missed. PostgreSQL cumulative statistics may refresh more slowly than the sampling interval; do not claim every metric is 250 ms fresh.

### 6.3 CPU and memory

At one-second intervals, collect PostgreSQL process CPU/RSS, JVM process CPU/RSS, host CPU and memory utilization, and container/cgroup measurements where available. Report process-level and host-level measurements separately because the load generator shares the host. Record gaps and sampler failures.

### 6.4 Instrumentation perturbation

The sanity comparison must include the complete monitoring stack: Hikari acquisition instrumentation, PostgreSQL session and lock samplers, JVM/process/host/cgroup CPU and memory samplers. Compare instrumented and uninstrumented runs under the same short workload and report observed changes in CPU, database latency, connection use, and sampling behavior. Do not invent an acceptable overhead threshold. State how measured perturbation could affect interpretation before using instrumented results to judge acceptance.

## 7. Notification and SSE delivery measurement

Notifications remain outcomes of swipe/match operations; do not assign them an independent share of total S6 HTTP operations. A held SSE connection proves only that a connection was open. A `GET /notifications` request count proves only that history was queried. Neither proves that an event was delivered.

For each notification/event, correlate a notification or event identifier with timestamps for:

1. Notification record committed/written.
2. Event emitted by the server.
3. Event received by the benchmark client.

Report each stage's counts and timestamps, end-to-end latency where the identifiers correlate, and delivery success rate (received events divided by emitted events eligible for delivery during the observation window). Also report records written versus events emitted, so enqueue/emission loss is visible. Keep reconnect/duplicate/missing-event checks explicit. Do not introduce a new production delivery guarantee or acceptance threshold here; report measured outcomes against existing applicable requirements and identify any unavailable instrumentation or correlation.

## 8. Metrics and acceptance criteria

For each operation, compare mixed p95 with the isolated p95 at its matched offered rate:

`cross_workload_increase_pct = ((mixed_p95 - isolated_p95) / isolated_p95) * 100`

Report p50/p95/p99, offered and actual rates, throughput, errors, timeouts, rejected/dropped counts, and Hikari acquisition p50/p95/p99. Also report active/idle/total/pending Hikari connections, PostgreSQL session/wait/lock observations, host/process resources, and notification/SSE stages where applicable. Do not infer pool pressure from throughput alone.

Steady-state fairness targets:

| Metric | Target |
|---|---:|
| Cross-workload p95 increase | ≤ 20% |
| Hikari acquisition latency p95 | ≤ 50 ms |
| Error/timeout rate | < 0.1% |

Calculate error/timeout rate over offered requests, with rejected, timed out, and dropped requests reported separately and included in the failure accounting. If acquisition latency cannot be measured reliably, mark it unavailable, document why, and do not claim that its target passed.

Overload/recovery targets, evaluated separately from steady-state fairness:

- Apply 2× nominal offered operation rate for 30 seconds, then nominal rate for 120 seconds.
- Recovery occurs only when every relevant operation's p95 is within 10% of its own pre-burst steady-state baseline for three consecutive one-second windows, Hikari pending connections are zero, and the error/timeout rate is below 0.1%.
- Record the time to recovery, window metrics, pending-connection series, and errors/timeouts. A run that does not meet all conditions within the 120-second recovery period fails the recovery criterion; do not redefine the window after observing results.

## 9. Conditional pool-size experiment

The current effective pool configuration is the primary baseline and must be measured before any candidate is proposed. Consider candidate pool sizes only if evidence shows acquisition wait materially contributes to a missed target and PostgreSQL has headroom. Start at current effective maximum `N + 5`; proceed in `+5` steps only when fairness improves without worsening PostgreSQL saturation. Change only pool maximum per candidate; keep every other Hikari setting and all other benchmark conditions fixed. These are experiment-only candidates; do not modify production configuration. If acquisition pressure or database headroom is not demonstrated, do not run pool-size candidates.

## 10. Reproducibility, artifacts, and run record

Each run directory must identify its phase and configuration and contain, at minimum:

- Run metadata: application SHA, benchmark-driver SHA, historical notebook SHA if applicable, HikariCP version and evidence source, environment/software versions, effective pool/Tomcat settings, workload parameters, chat share and split, derived S6 proportions, seed/dataset identifiers, warmup/duration, trial number, configured and actual offered rates/proportions, and instrumentation/sampling configuration.
- Raw per-operation request metrics and counts; raw Hikari acquisition observations and gauges; PostgreSQL snapshots and lock samples; process/host/cgroup samples; SSE record/emission/client-receipt correlation data; sampler errors and missed-sample counts.
- Per-trial correctness results, including match/swipe invariants, delivery observations, deadlocks, and errors; derived summaries with median and range across three independent runs.
- Instrumentation-overhead comparison and a clear statement of its measured perturbation and interpretive impact.
- Historical artifact recovery log identifying recovered raw bundles and any controls reproduced, with exact commit pins and reasons.

Do not execute the experiment until harness support and checkout/workload-configuration tests are complete, HikariCP's resolved version is recorded, required instrumentation is shown to collect its stated metrics, and the instrumentation-overhead sanity comparison is reported. No application code or production settings are part of this runbook's implementation scope.
