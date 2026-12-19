# Issue #10 — Bounded Database Admission Design

Status: **Implemented as a disabled-by-default candidate; not benchmark-proven.**

Implementation note: The MVC admission gate derives its global limit from the active Hikari datasource maximum at startup, caps swipes at that maximum minus the configured reserve, and rejects immediately with `503 SERVICE_BUSY`. Its feature flag defaults to false. Automated tests cover permit bounds and cleanup, MVC rejection, quota ordering, Hikari-derived capacity, and disabled startup. No performance experiment has been run; the initial two-slot reserve remains an unmeasured candidate value.

This design addresses GitHub Issue [#10](https://github.com/cnf166/HEART_LINK_PHASE_2/issues/10). The user has explicitly authorized proceeding despite the incomplete Issue #9 evidence. This document does not claim that admission control improves throughput or meets Issue #9's performance targets.

## 1. Decision

Choose **bounded admission control** as the single candidate intervention. Do not change Hikari pool settings.

The intervention is a process-local, nonblocking admission gate for database-backed HTTP requests, with a stricter in-flight ceiling for swipe requests. It rejects excess work immediately before controller execution and therefore before a database transaction or connection can start. It has no waiting queue.

Treat this as overload containment and a measurable candidate, not as a proven optimization. Keep it disabled by default. Enable it only for the controlled candidate comparison until the unchanged Issue #9 acceptance criteria pass.

### Why this is the smallest defensible candidate

- The application already uses one Hikari datasource and one transaction manager. Admission control can sit in the existing Spring MVC interceptor seam, after authentication and before controller/service execution.
- A fail-fast gate does not increase the number of connections PostgreSQL may receive. A larger pool could increase database concurrency and move contention into PostgreSQL without improving fairness.
- The current swipe implementation has already removed the old broad user-row locks. The remaining `pair_likes` row lock is pair-scoped; it applies to concurrent writes for the same unordered pair. A swipe bulkhead can bound simultaneous swipe requests while preserving capacity for other operations.
- The alternative pool increase is not justified by available measurements: the current effective pool size is not captured in this checkout, Issue #9 fairness and acquisition timings are unavailable, and database headroom under the target mixed workload is unmeasured.

The gate may reduce accepted throughput and cause 503 responses. That risk is explicit and is why the feature is disabled by default and must be compared with the unchanged baseline before production enablement.

## 2. Evidence and its limits

### Issue #7 and Issue #26

Issue [#7](https://github.com/cnf166/HEART_LINK_PHASE_2/issues/7) is closed as partially done. Its comment reports that PR #25 compared row locks with `pair_likes` plus a single-statement swipe at 3,000 users: three runs per variant, swipe p50 down 9%, p95 down 77%, no observed lock waits, and zero correctness-audit failures. The same comment says Zipf hot-profile traffic, advisory-lock comparison, and clean post-seed tails were not covered. Those reported results are not evidence of Issue #9 mixed-load fairness.

Issue [#26](https://github.com/cnf166/HEART_LINK_PHASE_2/issues/26) remains open. It calls for a three-way hot-profile comparison of row locks, pair advisory locks, and `pair_likes`, with hot/cold latency and post-seed stabilization. Its results could change whether Issue #10 remains useful.

### Issue #9

Issue [#9](https://github.com/cnf166/HEART_LINK_PHASE_2/issues/9) is closed, but the tracked [baseline report](benchmark-baseline-report.md) contains the historical Phase 1 and earlier Phase 2 S1–S7 summary, not the approved matched-rate chat mixed-load fairness measurements. The [Issue #9 runbook](issue-9-measurement-runbook.md) retains the agreed targets: cross-workload p95 increase ≤20%, Hikari acquisition p95 ≤50 ms, and errors/timeouts <0.1%. It also requires instrumented overhead and recovery evidence. The local harness work does not provide those application measurements.

The current application/benchmark source therefore supports a mechanism hypothesis, but it does not establish that pool contention remains material after the `pair_likes` change or that this intervention will pass the targets.

## 3. Current architecture and root-cause analysis

### Request and transaction path

`POST /api/v1/swipes` is authenticated by `JwtAuthFilter`, then passes through the per-account rate-limit interceptor before `SwipeService.swipe`. The swipe method owns a `READ_COMMITTED` transaction. It calls one native repository statement that inserts into `swipes` and, for a newly inserted LIKE, upserts `pair_likes`. If the result is mutual, `MatchService.createForMutualLike` joins the existing transaction; it writes the canonical match, then `NotificationService.recordMatchCreated` requires that transaction and writes both notification rows. The SSE event is published from those persisted notification records. These writes are currently atomic.

The relevant source is [SwipeService.java](../../../heartlink/src/main/java/com/example/heartlink/swipe/SwipeService.java), [SwipeRepository.java](../../../heartlink/src/main/java/com/example/heartlink/repository/SwipeRepository.java), [MatchService.java](../../../heartlink/src/main/java/com/example/heartlink/match/MatchService.java), and [NotificationService.java](../../../heartlink/src/main/java/com/example/heartlink/notification/NotificationService.java).

### What can still contend

- Concurrent swipes for different unordered pairs update different `pair_likes` keys. The old behavior that serialized unrelated requests through common user rows is no longer in the current repository implementation.
- Concurrent reciprocal likes for the same pair serialize on that pair's unique `pair_likes` row so exactly one request observes the transition to mutual. That wait occurs within the swipe transaction and can occupy a Hikari connection until commit.
- A mutual swipe also inserts the match and two notifications before commit. This adds work to the transaction that completes the mutual pair.
- Hikari pool wait, PostgreSQL CPU/lock pressure, and cross-workload latency after this code change have not been measured. The Issue #26 hot-profile experiment remains open.

Thus the root cause is not confirmed as a general pool-capacity shortage. This design is a conservative fail-fast candidate for concurrency bursts; it does not remove same-pair serialization or make its transaction shorter.

## 4. Pool and PostgreSQL connection budget

The application POM uses Spring Boot `4.1.1` and the JPA starter but sets no `spring.datasource.hikari.*` values. `application.properties` sets datasource URL/credentials and JPA behavior only. Environment overrides may alter the runtime pool, so do not treat the historically documented pool size of 10 as an effective runtime fact.

The benchmark-specific [docker-compose.local.yml](../../../heartlink/docker-compose.local.yml) explicitly sets PostgreSQL `max_connections=200`. The general [docker-compose.yml](../../../heartlink/docker-compose.yml) does not set `max_connections`, and no production deployment limit is recorded in this checkout. The actual connection budget is therefore **unknown outside that local benchmark compose configuration**. Other clients, administrative sessions, and monitoring connections also consume PostgreSQL sessions.

At application startup, the candidate must read the live `HikariDataSource` maximum pool size `P` without setting or changing it. The admission limits are derived from that effective value. Fail startup when admission is enabled but the datasource is not Hikari, the pool size cannot be resolved, or configuration is invalid; never silently fall back to a guessed pool size.

## 5. Technical design

### Deep module and seam

Introduce one internal `DatabaseAdmission` module with a small interface:

- `tryAcquire(requestClass)` returns either an idempotent lease or a rejection decision immediately.
- `requestClass` distinguishes `SWIPE` from `OTHER_DATABASE_HTTP`.
- The implementation maintains a global in-flight count and a swipe-specific count using bounded counters. It stores no per-user keys, has no queue, and does not block a request thread.
- The Spring MVC `HandlerInterceptor` is the HTTP adapter. It runs after `JwtAuthFilter` and before controller argument resolution, controller logic, service calls, or database access.

Apply the adapter to `/api/v1/**`, including public authentication routes that access the database. Exempt non-API documentation/static routes. Classify the exact swipe route and method as `SWIPE`; all other database-backed API handlers are `OTHER_DATABASE_HTTP`.

For a single effective Hikari maximum `P`, use:

- `global_limit = P` admitted database-backed HTTP requests.
- `swipe_limit = P - reserved_non_swipe_slots` concurrent swipe requests.
- Initial experiment candidate: `reserved_non_swipe_slots = 2`. This is an explicit sensitivity starting point, not a value derived from observed traffic. Keep it configurable and compare it against the no-gate baseline; do not describe it as production-tuned.

Require `1 <= reserved_non_swipe_slots < P`. When enabled, invalid values fail startup. If `P=10`, the initial candidate admits at most 10 database-backed HTTP requests at a time, of which at most 8 are swipes. If the effective pool differs, derive limits from its actual `P`; do not hard-code 10.

Acquire the global permit first with a nonblocking attempt. For a swipe, also attempt the swipe permit. If either attempt fails, release any permit already acquired and reject. No permit acquisition may wait. The global cap bounds admitted HTTP work against the single pool; the swipe sub-limit prevents admitted swipe requests from occupying the entire cap while other workloads are waiting for service.

### Permit lifecycle

- Attach the lease to a request attribute only after all required permits are acquired.
- Release once in `afterCompletion`, including controller exceptions and response failures.
- For Spring MVC async handling, release in `afterConcurrentHandlingStarted` after the handler has returned control. The current SSE subscription performs its database user check before returning its `SseEmitter`; it must not hold a database admission permit for the lifetime of the stream. Make lease release idempotent to tolerate async redispatch and error paths.
- No service method, repository, transaction annotation, SQL statement, or database schema changes are part of this design.

### Ordering with the existing per-account rate limit

Run authentication first, then database admission, then the existing per-account rate limiter, then the controller. This ensures an overloaded request rejected by the global gate does not consume a per-account swipe/message quota. Under saturation, a request may receive a 503 before it would otherwise receive the existing 429; outside saturation, current per-account 429 behavior remains unchanged.

## 6. Configuration and reversibility

Add only application-level settings; do not edit Hikari or Tomcat settings:

```properties
app.db-admission.enabled=${DB_ADMISSION_ENABLED:false}
app.db-admission.reserved-non-swipe-slots=${DB_ADMISSION_RESERVED_NON_SWIPE_SLOTS:2}
```

The default-off setting preserves existing behavior. In the candidate benchmark, enable with `DB_ADMISSION_ENABLED=true` and explicitly record the effective Hikari maximum, derived global/swipe limits, and reserved-slot setting. The application must not change pool size as part of computing these limits.

Rollback is `DB_ADMISSION_ENABLED=false` followed by the normal application restart. This removes the gate while leaving Hikari settings, transactions, schema, and existing rate limiting unchanged. No migration or data cleanup is needed.

## 7. Failure and overload behavior

- **Capacity available:** proceed immediately to the existing per-account limiter and controller.
- **Global or swipe cap full:** reject immediately before controller execution and before any database connection can be acquired. Return HTTP `503 Service Unavailable`, JSON in the existing `{ "error": { "code", "message" } }` shape, code `SERVICE_BUSY`, and `Retry-After: 1`.
- **Wait timeout:** admission wait is exactly zero; no request waits for a permit. Hikari's configured connection-acquisition timeout is not modified. A database timeout after admission remains a database failure and must not be mislabeled as an admission rejection.
- **Recovery:** every completion/failure releases its lease; capacity is available to the next request immediately. No background queue needs draining. Process restart clears in-memory counters.
- **Configuration failure:** fail application startup when enabled and the live pool capacity or required reserve cannot be validated. Do not start with an unbounded or guessed permit count.
- **Multiple instances:** this is a single-process gate, consistent with the current single-instance scope. If deployment adds replicas, limits multiply per replica and this design must be recalculated; do not claim a cluster-wide cap.

Admission rejection is a visible API behavior and can reject legitimate work if the configured cap is too low. The candidate must report 503s separately and count them as errors/rejections for Issue #9 acceptance; it cannot pass by hiding offered requests.

## 8. Data consistency and concurrency guarantees

- The gate executes before transactions. A rejected request writes nothing and cannot hold a database connection while waiting, because it never waits.
- An admitted swipe follows the existing single `SwipeService` transaction. Swipe insertion, `pair_likes` mutuality, canonical match insertion, and both notification writes remain atomic.
- The gate does not serialize all swipes on a single mutex. Distinct request leases can execute concurrently up to configured caps. Same-pair reciprocal LIKEs remain coordinated by the unique pair row.
- Duplicate swipe behavior remains unchanged (`409 ALREADY_SWIPED`); swipe retry idempotency is not introduced by Issue #10.
- Lease release must be exactly once under normal completion, controller exception, async transition, and cancellation/disconnect.

## 9. Testing and measurement strategy

### Automated tests

1. **Configuration:** effective `P` is read from the live datasource; derived limits are correct; invalid pool/reserve combinations fail startup; feature-off registers no effective gate.
2. **Boundedness:** concurrent acquisition never exceeds global `P` or swipe `P-R`; counters stay bounded; no queued waiters or thread parking occur.
3. **Pre-database rejection:** when full, a request receives 503, `Retry-After`, and the `ApiError` JSON shape; controller/service/repository is not invoked.
4. **Release:** leases release exactly once after successful response, validation/controller failure, thrown exception, and async/SSE handoff. A later request is admitted after capacity returns.
5. **Existing rate limiting:** requests outside capacity retain current 429/`Retry-After` behavior; admission rejection does not consume the per-account quota.
6. **Business invariants:** retain and run existing PostgreSQL integration tests for simultaneous reciprocal likes, duplicate swipes, one canonical match, two notifications, atomic rollback on match/notification persistence failure, and no deadlocks. Add a mixed concurrent test to ensure the admission module does not alter those results.
7. **Disable rollback:** with the feature disabled, the same requests follow the unchanged path and no `SERVICE_BUSY` response is generated.

### Benchmark acceptance

Compare the unchanged configuration with the candidate on the same pinned application SHA, dataset, seed, Kaggle resource envelope, offered-rate schedules, warmup, duration, generator, Hikari settings, and PostgreSQL settings. Run three independent trials and report median and range; apply the existing 5%/range-crossing rerun rule.

For the candidate, report per-operation offered, started, completed, rejected, timed-out, failed, and dropped counts; p50/p95/p99; throughput; generator lag; `SERVICE_BUSY` count; Hikari acquisition percentiles and gauges; PostgreSQL sessions/locks/CPU; process/host CPU and memory; and the overload recovery series. Compare mixed p95 against matched-rate isolated p95 using the existing formula.

Keep Issue #9 targets unchanged: cross-workload p95 increase ≤20%, Hikari acquisition p95 ≤50 ms, and errors/timeouts <0.1%. Count admission 503s as rejected errors in that accounting. Apply the approved 2×/30-second burst and 120-second recovery rule. A candidate that only lowers latency by rejecting enough traffic is a failure; it must sustain offered rates and satisfy the error budget. Report any achieved throughput loss; no unmeasured optimization claim is permitted.

If the feature misses targets, increase the swipe reserve only as a new, explicitly recorded candidate; do not tune Hikari or add another mechanism in the same comparison. If admission does not improve fairness without violating the error budget, disable it and revisit after Issue #26/Issue #9 evidence.

## 10. Alternatives considered

### Hikari maximum pool size increase

Not selected. The current effective maximum is not verified, acquisition percentiles are unavailable, and PostgreSQL headroom under the mixed workload is not measured. The local benchmark compose file allows 200 PostgreSQL connections, but that is not the production connection budget and does not prove CPU or lock headroom. Increasing Hikari could raise simultaneous database work and move contention into PostgreSQL. Reconsider only with evidence that acquisition waits materially contribute to a miss and the target database has headroom, following the Issue #9 runbook's one-variable `N+5` candidate rule.

### No intervention / close Issue #10

This is the likely outcome if later measurements show no persistent target miss after `pair_likes`, as the Issue #10 comment suggests. It is not chosen here because the user's instruction explicitly authorizes designing Issue #10 without waiting for Issue #9. The proposed gate remains disabled by default and still must prove useful in the candidate measurement.

### Multiple pools, transaction managers, database locks, or external queue

Not selected. These add connection-budget, transaction-atomicity, deployment, and operational complexity not justified by the current single-instance codebase. A queue would also add latency and recovery semantics; the chosen gate has no queue.

## 11. Rollback plan

1. Set `DB_ADMISSION_ENABLED=false` and restart the application.
2. Confirm startup metadata shows admission disabled and request behavior uses the existing path.
3. If code must be removed, revert only the admission module, MVC adapter/configuration, properties, tests, and documentation. No datasource, Hikari, Tomcat, transaction, schema, or persisted data rollback is required.

## 12. Implementation-ready acceptance criteria

- The candidate is only a bounded, nonblocking admission gate; no Hikari/Tomcat setting or production dependency changes.
- Runtime global limit never exceeds the effective single Hikari maximum; swipe limit is lower by the explicitly configured non-swipe reserve.
- Permit exhaustion produces immediate `503 SERVICE_BUSY` with `Retry-After`; no unbounded queue, blocking permit wait, or acquired DB connection exists for the rejected request.
- Permits release exactly once across success, exception, and current SSE async handoff.
- Existing 429 rate-limit behavior and swipe/match/notification atomicity remain intact when admission passes.
- The feature is disabled by default and reverses with one environment setting plus restart.
- Benchmark comparison uses the unchanged Issue #9 conditions and acceptance criteria. No performance claim is made until the candidate passes those measurements.

## 13. Unresolved facts to record during implementation

- Effective Hikari maximum and timeout settings on the selected runtime; source defaults are not enough.
- Effective PostgreSQL `max_connections`, reserved/superuser capacity, and connections used by app, benchmark monitor, and any other clients in the test environment.
- Whether the final deployment remains exactly one application instance.
- Whether Issue #26 changes the swipe implementation or shows the hot-profile pressure has disappeared.
- Whether the initial two-slot non-swipe reserve gives acceptable rejection and fairness behavior; this is a tunable candidate, not an assumed production quota.
