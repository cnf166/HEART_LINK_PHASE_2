# Heartlink Phase 2 Technical Specification

**Status:** Approved investigation and acceptance plan; implementation choices remain benchmark-gated.

**Scope:** Improve measurable database performance, concurrency behavior, retry safety, and abuse resistance while preserving Phase 1 behavior. This document does not authorize implementation or select unmeasured designs.

## 1. Problem Statement

Phase 1 delivers the Heartlink backend as a Java 21 / Spring Boot monolith backed by PostgreSQL. Its core behavior is correct, but synthetic benchmarks and documented risks show that response time and database work can degrade as swipe history grows, popular profiles attract concurrent swipes, and clients poll chats without new messages. All workloads share database capacity. Network retries can leave clients unsure whether a swipe succeeded, and repeated chat sends can create duplicate messages. There is no rate limiter.

Phase 2 will investigate these six concerns:

1. Swipe locking and hot-profile contention.
2. Recommendation query cost as swipe history grows.
3. Connection-pool contention across mixed workloads.
4. Chat polling reads and message delivery.
5. Idempotency and retry safety for swipe and chat writes.
6. Rate limiting and abuse prevention.

Every performance change must beat a pinned baseline on the same Kaggle environment and satisfy correctness checks. Phase 1 behavior remains the reference. Work will be implemented only for a demonstrated target miss or correctness/abuse gap.

## 2. Existing Architecture

The application is a single Spring Boot service using Spring MVC, Spring Data JPA/Hibernate, PostgreSQL, JWT authentication, and SSE. Functional modules include user, recommendation, swipe, match, chat, notification, and auth. Controllers delegate to services, which use shared repositories and a single datasource. Compose runs the app and PostgreSQL as separate services. The current deployment target for Phase 2 remains one app instance plus PostgreSQL.

Relevant existing behavior:

- `SwipeService` uses a READ_COMMITTED transaction and pessimistic locks on both user rows, acquired in ascending ID order. It writes the directed swipe, checks for the reverse like, and delegates mutual-like match creation.
- `MatchService` creates a canonical unordered match and two notifications within the swipe transaction. Unique constraints protect directed swipes, unordered matches, and per-user match notifications.
- Recommendations exclude the caller and every outgoing swipe, order users by ID, and limit the result. Incoming likes remain eligible. The `swipes` unique index on `(swiper_id, target_id)` supports the anti-join lookup. Requests restart from the beginning; there is no recommendation cursor.
- Chat reads the latest messages or older pages via `before`; the `(match_id, id)` index supports this. Polling the latest page repeats reads when no message arrived. Send locks the match row, verifies membership and active status, then inserts the message. Unmatch updates the same match row, preventing sends after cancellation completes.
- SSE notification emitters are held in application memory. Notification events are emitted after commit; events are best-effort and there is no replay mechanism.
- All request paths share one datasource and Hikari pool. The benchmark documents the Phase 1 defaults as 10 connections and 200 Tomcat request threads; these values are retained for baseline runs.
- No request rate limiter exists. Swipe retries may return `409 ALREADY_SWIPED` even when the first request committed; repeated chat POSTs may create additional messages.

The Kaggle notebook contains S1–S7 covering recommendation history, swipe throughput, concurrent match correctness, hot profiles, notification SSE, mixed sessions, and chat. Its repository default points to a different repository/branch and does not pin a ref. This is a reproducibility defect; the workloads remain the baseline, while the repo/ref configuration must be corrected for Phase 2 comparisons.

## 3. Quality Attribute Scenarios

The following thresholds are the agreed **working Kaggle pass/fail targets**, not production SLAs. They apply to the specified workloads and hardware envelope.

| Attribute | Stimulus and environment | Observable response and pass target |
|---|---|---|
| Recommendation performance | Authenticated client with 20,000 outgoing swipes; 50,000-user dataset; S1 at 8 clients | API p95 ≤35 ms, SQL execution time ≤7.5 ms, and ≥340 RPS. At H=0, p95 regression is ≤10%. |
| Swipe performance and correctness | Uniform versus Zipf 1.2 target distribution; S2/S3/S4; 32 clients for target comparison | Zipf total throughput ≥1,235 RPS; hot-target p95 ≤45 ms; throughput loss versus uniform ≤5%; zero invariant violations and deadlocks. |
| Mixed-workload fairness | Recommendations, uniform and hot swipes, chat reads/sends, match listing, and notifications share the application and database | Chat/read p95 increase over their isolated-load p95 ≤20%; pool acquisition p95 ≤50 ms; errors and timeouts <0.1%. |
| Chat responsiveness and read efficiency | 1,000 open chats under polling or push comparison | Message visibility p95 ≤2 s; idle polling produces ≤100 database reads/s per 1,000 chats; reconnect recovery yields no missed or duplicate client-visible messages. |
| Retry safety | Response lost after a committed swipe or message, followed by retries within the key lifetime | No duplicate business effect. Same user/operation key with the same payload replays the original result; the same key with a different payload conflicts. Key lifetime is 24 hours. |
| Abuse controls | Normal traffic and measured abusive bursts once a limiter is justified | False rejection rate ≤0.1%; over-limit responses use HTTP 429 and `Retry-After`; legitimate per-user rate and burst headroom are at least 3× measured p99 rate and observed legitimate bursts. Quotas remain unset until traffic is measured. |

Correctness thresholds are absolute, not statistical: every required correctness assertion must pass in every benchmark run.

## 4. Current Bottlenecks

The Phase 1 evaluation is an environment-specific reference, not a production estimate:

- Recommendation API throughput fell from about 2,038 RPS at H=0 to 170 RPS at H=20,000; reported SQL time at H=20,000 was 14.69 ms and API p95 was 67.29 ms.
- Zipf 1.2 hot-profile traffic reduced swipe throughput by about 14% versus uniform traffic; hot-profile p95 was about 55.07 ms versus 41.16 ms.
- One thousand chat pollers at a two-second interval generated about 499 reads per second and re-read unchanged recent messages.
- The shared 10-connection pool may be a source of contention, but the prior swipe plateau did not distinguish pool saturation from CPU saturation.
- Current swipe row locks serialize unrelated pairs that share either user. Relaxing them without equivalent mutual-like coordination can lose a match when reciprocal swipes race.
- Recommendation queries repeatedly evaluate the ordered prefix containing already-swiped users. Existing index use and query-plan behavior must be confirmed before adding indexes or maintaining state.
- Chat SSE capability exists for notifications, but chat has no SSE stream or replay cursor. Existing emitters are in-memory and best-effort.
- Retries have no common persisted request/result contract for swipe and chat. A swipe uniqueness conflict protects rows but does not replay a successful response; a chat retry may insert another row.
- There is no rate limiter. A valid JWT does not prevent a user or bot from making many distinct writes.

## 5. Proposed Architecture

Keep the existing single Spring Boot application, one PostgreSQL database, shared domain modules, and current Phase 1 transaction boundaries as the working architecture. Do not add Redis, Kafka, service decomposition, or other infrastructure unless measurements show the agreed targets cannot be met within the current deployment model.

The following are approved experiment sequences, not final implementation selections:

| Concern | Agreed experiment sequence | Design outcome still open |
|---|---|---|
| Recommendation | Capture `EXPLAIN (ANALYZE, BUFFERS)` and verify the current `(swiper_id, target_id)` index first. Compare keyset pagination only if the optimized existing query misses target. Consider a maintained candidate queue last. | Query/index tuning versus keyset pagination; a queue requires additional evidence. |
| Swipe locking | Compare current ordered user-row locks with a PostgreSQL transaction-scoped advisory lock keyed from the canonical user pair. Preserve correctness and match/notification atomicity in both variants. | Whether pair advisory locking improves latency/throughput enough to adopt it. Lock table is deferred unless advisory locking fails a requirement. |
| Pool contention | Measure the current shared pool, acquisition wait, and per-workload latency first. Test pool sizing only if contention explains a missed target. | Pool size, timeouts, or any bulkhead/isolation mechanism. |
| Chat | Compare current polling, cursor-based polling, and existing SSE under isolated and mixed load; verify reconnect behavior. | Polling interval/cursor contract versus SSE hints plus database catch-up. |
| Retries | Apply a common external contract to swipe and chat: user + operation scope, 24-hour retention, same-payload replay, changed-payload conflict. | Persistence mechanism, fingerprint format, exact replayed response shape, and expiration cleanup. |
| Rate limiting | Measure legitimate and abusive traffic distributions first. Implement a limiter only if evidence establishes an abuse gap; derive quotas from measured legitimate usage. | Counter location, endpoint/account/IP scope, refill behavior, and actual quotas. |

The single-instance deployment is part of the current target. Any proposal that depends on multi-instance coordination is out of scope until deployment requirements change.

## 6. Architecture Decision Records

No implementation ADR has been accepted yet. The following constraints are agreed and should guide implementation proposals:

- **Phase 2 deployment constraint:** benchmark and target one Spring Boot app instance plus PostgreSQL. Added infrastructure requires measured evidence that the targets cannot be met otherwise.
- **Benchmark-first design rule:** the experiment sequences in Section 5 determine whether a proposed design is adopted; no unmeasured architecture choice is implied by this specification.
- **Phase 1 invariant rule:** match creation and its two notifications remain atomic with the mutual swipe; unmatch continues to prevent subsequent sends; recommendation exclusions remain unchanged.

If implementation selects a meaningfully hard-to-reverse alternative after measurement (for example, a maintained recommendation queue or separate pools), record that selection and its evidence as an ADR before or with implementation. Do not create ADRs for options that have not been selected.

## 7. Component Responsibilities

Responsibilities below identify existing seams and required behavior; exact class changes depend on benchmark results.

| Component seam | Responsibility in Phase 2 |
|---|---|
| Recommendation service/repository | Preserve exclusion/order/business semantics; expose measurable query behavior and, if adopted, continuation state that cannot be transferred between users. |
| Swipe service/repositories and match service | Coordinate duplicate and reciprocal swipes; maintain one canonical match; atomically persist match and both notifications; collect lock and transaction measurements. |
| Chat service/repository/controller | Preserve authorization, active-match checks, `before` history behavior, and cancellation race semantics; provide idempotent message creation and the chosen new-message discovery behavior if approved. |
| Notification/SSE stream | Continue post-commit notification delivery. If reused for chat, events are hints for durable message retrieval; reconnect recovery reads PostgreSQL and deduplicates by stable message ID. |
| Data source/pool configuration | Expose measurable acquisition wait, pending count, and timeout behavior. Any setting change must be justified by mixed-load results. |
| Rate-limit boundary (if justified) | Identify the authenticated principal and chosen request scope, enforce only evidence-based quotas, return 429 with `Retry-After`, and expose rejection/overhead metrics. |
| Kaggle harness | Pin repository and commit, retain existing controls, capture environment/results, add the agreed mixed-chat and sensitivity scenarios, and audit correctness. |

## 8. Database Changes

No schema change is selected or authorized by this specification. Changes are conditional on the benchmark outcome:

- **Swipe pair advisory lock:** PostgreSQL transaction-scoped advisory locks require no lock-table schema. Canonical pair-key construction must be deterministic and safe; collision behavior must only cause extra serialization, never missed coordination.
- **Recommendation keyset pagination:** may require only an API cursor and query change. A maintained candidate queue would require new stored state and consistency handling and remains the last option.
- **Pool tuning:** configuration-only unless evidence justifies a separate resource boundary. No transaction may split swipe, match, or notification writes across pools/databases.
- **Chat cursor/SSE:** the existing `(match_id, id)` message index and stable message IDs may be sufficient. Do not add a broker or event table without a demonstrated need.
- **Idempotency:** a durable key/result record may require a new table and indexes, but its shape is not decided. The key and recorded outcome must commit atomically with the swipe/message and related effects; expired records must not be removed before the 24-hour contract ends.
- **Rate limiting:** an in-memory counter needs no schema but resets on restart; a database counter requires schema and adds database writes. Select neither without measured requirements.

If schema work is later selected, use additive, backward-compatible migrations first. Do not drop existing constraints/indexes or delete business data as part of the initial rollout.

## 9. Concurrency and Consistency Guarantees

All Phase 1 guarantees remain mandatory:

1. A user may have only one swipe for a directed user pair.
2. Two reciprocal likes create exactly one canonical unordered match and exactly two notifications in the same transaction as the completing swipe. Any failure rolls back the complete set.
3. Concurrent A→B and B→A requests cannot commit reciprocal likes without producing one match. Any replacement lock strategy must pass the real PostgreSQL race tests and avoid deadlocks.
4. Recommendations never include the caller or an outgoing-swiped user; incoming likes remain eligible. Pagination cannot skip eligible profiles permanently or re-serve a swiped profile.
5. A message send must authorize a member of an active match. Once unmatch completes, later sends and reads are rejected according to the existing API contract. A request already accepted before cancellation may complete under the existing documented semantics.
6. Persist the message before emitting a chat event. Events may be duplicated or lost; reconnect recovery must retrieve committed rows from PostgreSQL, and clients must deduplicate by message ID so no message is lost or shown twice after recovery.
7. A same-key/same-payload retry for the same authenticated user and operation creates no second effect and returns the stored result for 24 hours. A different payload under that key conflicts. Key acquisition and business effects must be concurrency-safe and atomic.
8. Rate-limit checks must be safe under concurrent requests according to whichever quota semantics are selected. A limiter may reject only requests over the selected limit and must not change authorization or business invariants.

## 10. Benchmark Methodology

### Baseline and environment

- Use `heartlink/benchmark/heartlink_kaggle_bench.ipynb` as the baseline harness and retain exact existing S1–S7 controls and their workload parameters.
- Correct the notebook's repository/ref selection: use `cnf166/HEART_LINK_PHASE_2`, not its current different-repository default, and pin each run to an exact commit. Run controls at Phase 1 reference `b7fd0cb` and current baseline `6703b4fe7c33d319a0eb9154033e9719d3e48974`; pin every candidate commit too.
- Keep the Kaggle environment fixed at 4 vCPU / 32 GB with application, PostgreSQL, and load generator colocated. Record available CPU/memory, process saturation, JVM/PostgreSQL resource use, and benchmark environment metadata. Do not compare results across changed resource envelopes as if they were equivalent.
- Retain the existing 50,000-user population, histories through H=20,000, Zipf 1.2, S2 concurrency sweep, S7 chat histories/pollers, database/JVM settings, data seeds, and warmup/run durations. Preserve all controls for apples-to-apples comparison.
- Add sensitivity runs only for uncertain assumptions and add chat reads/sends to S6 mixed load. Keep a dedicated comparison run so the existing S6 control remains intact.

### Controlled experiment order and measurements

1. Rerun `b7fd0cb` and `6703b4fe7c33d319a0eb9154033e9719d3e48974` controls.
2. Recommendation: explain plan and existing index first; then test keyset only if needed; queue last. Capture API p50/p95/p99 and RPS, SQL execution time, shared blocks, database CPU/request, plan, and result/cursor correctness.
3. Swipe: compare row locks with pair advisory lock. Capture uniform and Zipf RPS, hot/cold p50/p95/p99, lock waiters/time, deadlocks/retries, errors, CPU, and invariant audit.
4. Mixed pool: baseline current settings first; capture per-workload latency/RPS, pool active/idle/pending and acquisition waits, timeouts/errors, PostgreSQL sessions/lock waits/CPU, JVM CPU, and recovery after burst. Tune one pool variable at a time only if data supports it.
5. Chat: compare current latest-page polling, cursor polling, and existing SSE. Capture request and DB reads/s, returned rows/bytes, DB/JVM CPU, pool wait, message visibility p95, open connections and memory, reconnect/missed/duplicate counts. Include chat workload in mixed testing.
6. Retry: fault-inject response loss after commit; race same-key retries and different payloads; test expiry boundary and reciprocal-swipe timing. Measure extra write latency, throughput, pool use, record/index growth, and cleanup cost.
7. Rate limiting: only if the traffic-distribution study demonstrates need, test below-limit legitimate traffic, realistic bursts, sustained abuse, and many users. Capture accepted/rejected RPS, false rejections, overhead p95/p99, counter contention, and read/chat latency under abusive swipe load.

### Repetition and reporting

- Run each pinned baseline and candidate three independent times. Report median and range for every performance metric and all run-level correctness results.
- Require every correctness check to pass in every run. Any failure rejects the candidate regardless of speed.
- Treat a result as borderline when the median is within 5% of a threshold or its run range crosses the threshold; rerun borderline or otherwise high-variance results and report the additional runs separately.
- Change one design variable per comparison where feasible. Record commit, notebook revision, parameters, seed, hardware/resource metadata, configuration, and raw CSV/results so the comparison is reproducible.
- A performance improvement is accepted only when the candidate meets the relevant target and demonstrates improvement over its pinned baseline without violating another quality target or Phase 1 invariant.

### Documented harness adaptation

The notebook's repository mismatch and unpinned `main` default make results incomparable to this repository and to a known baseline. Correcting those inputs is required for reproducibility. Do not otherwise replace the S1–S7 controls; add only the agreed sensitivity and mixed-chat coverage.

## 11. Testing Strategy

Testing is required for eventual implementation; no tests are being added or run as part of producing this specification.

- **Swipe and match integration tests:** extend the existing PostgreSQL-backed API/service race coverage for reciprocal and duplicate swipes, high-contention pairs, rollback on match/notification failure, canonical match uniqueness, and exactly two notifications. Exercise both lock candidates if advisory locking is prototyped.
- **Recommendation behavior/query tests:** verify self/outgoing exclusions, incoming-like eligibility, deterministic order, sparse/exhausted candidate sets, concurrent swipe effects, and pagination continuation/ownership if keyset pagination is selected. Pair behavior assertions with captured query plans/performance measurements.
- **Pool/mixed-load tests:** use the existing API boundary with a real PostgreSQL datasource to measure acquisition waits, timeouts, and per-workload fairness; test overload recovery. Unit tests alone cannot establish pool contention behavior.
- **Chat integration tests:** verify current authorization and cancellation semantics, cursor polling if selected, durable commit before event, reconnect recovery, stable-ID deduplication, and concurrent sends. Exercise real SSE connections for any delivery option selected.
- **Idempotency API tests:** lose the response after commit, retry same key/same payload, retry same key/different payload, race simultaneous same-key calls, cross-user key isolation, expiry, and concurrent reciprocal swipe state. Assert one effect and the agreed replay/conflict response.
- **Rate-limit tests:** if a limiter is justified, test per-scope boundary/burst/refill behavior, concurrent requests, `429` plus `Retry-After`, false rejection of legitimate distributions, restart semantics, and impact on chat/read latency.
- **Benchmark correctness audits:** query database state after every run for duplicate/missing swipes, matches, notifications, or messages and for any prohibited post-cancellation sends. All correctness assertions have zero tolerance.

Use existing test seams at the API/service and PostgreSQL integration boundary. Do not substitute an in-memory database for transaction, lock, or query-plan acceptance evidence.

## 12. Rollback Strategy

Implementation has not started. For a future selected change, rollback must restore the prior behavior without breaking Phase 1 data or invariants:

- Keep the baseline implementation available for comparison and deploy one measured change at a time. If a candidate misses target or correctness checks, revert the application change and restore prior configuration.
- Any runtime choice between old and new query/lock/delivery behavior should be reversible during rollout where practical. Do not adopt a design that needs an irreversible data transformation before it meets acceptance.
- Use additive, backward-compatible database migrations. Roll back application code before considering schema removal; preserve key/result and business data until the retry retention period and migration safety window have passed.
- Revert connection-pool settings to the measured baseline if fairness, timeouts, or database saturation regress.
- Disable a rate limiter or return to the prior no-limit behavior if it causes false rejections above target, while retaining measurements needed to revise the policy.
- SSE delivery failure must not roll back or lose a committed chat message; clients recover from PostgreSQL by cursor. Reverting push delivery must leave polling/history access available.

## 13. Acceptance Criteria

Phase 2 implementation is ready for acceptance only when all applicable criteria are met:

1. The exact `b7fd0cb`, current `6703b4fe7c33d319a0eb9154033e9719d3e48974`, and candidate commits are pinned and run in the fixed Kaggle environment. Existing S1–S7 controls are retained; documented harness repository/ref correction is applied.
2. Every implemented performance area meets its Section 3 target across the agreed repeated-run rule. Report median/range and retain raw results. A result in the 5% borderline band or crossing threshold has additional runs.
3. All correctness checks pass in every run: zero missing/duplicate swipe, match, notification, or chat effects; zero missed mutual-like matches; zero prohibited post-unmatch sends; and zero missed/duplicate client-visible chat messages after reconnect.
4. Swipe, match, notification, recommendation, chat authorization, and cancellation behavior remain compatible with the Phase 1 invariants listed in Section 9.
5. Same-key/same-payload swipe and chat retries within 24 hours replay the original result without duplicate effects; changed payload under the same user/operation key conflicts; another user's key cannot reveal or replay the caller's result.
6. Rate limits are implemented only if measured legitimate/abusive distributions establish a gap. If implemented, false rejects remain ≤0.1%, over-limit responses include 429 and `Retry-After`, and normal traffic retains required headroom.
7. No additional infrastructure or schema state is introduced without a documented, benchmark-supported need and a rollback path.
8. Any selected architecture trade-off is recorded with its measurement evidence; unresolved options remain explicitly deferred rather than treated as accepted decisions.
