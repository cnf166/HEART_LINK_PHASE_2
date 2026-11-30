# Heartlink Phase 2 decision map

> This is a local Wayfinder map because GitHub Issues are disabled for `cnf166/HEART_LINK_PHASE_2`. No issues were created, and no implementation changes were made. The map records evidence and decisions still needed; it does not choose infrastructure or prescribe a final design.

## Destination

Produce a Phase 2 backend plan/spec for the six quality concerns below. Each area must have an agreed objective, selected approach, consistency/concurrency requirements, and repeatable acceptance benchmark before implementation begins.

## Notes

- Heartlink is a Java 21 / Spring Boot monolith using Spring Data JPA, Hibernate, PostgreSQL, JWT, and SSE. The application and database currently run as one app plus one PostgreSQL service in Compose.
- Phase 1 behavior and its correctness constraints must remain the baseline: a mutual like creates one canonical match and two notifications atomically; cancelling a match prevents later message sends; recommendations omit self and outgoing swipes.
- Avoid adding Redis, Kafka, service decomposition, or other infrastructure without evidence that an in-process or PostgreSQL-backed design cannot meet the agreed targets.
- Read `README.md`, `heartlink/docs/`, `heartlink/benchmark/heartlink_kaggle_bench.ipynb`, entity mappings, repository queries, relevant services, configuration, Compose files, and tests before turning a question into implementation work.
- **Benchmark reproducibility issue:** the notebook defaults to cloning `viet2005-68/HEART_LINK` on `main`, with no pinned ref. This does not identify this checkout (`cnf166/HEART_LINK_PHASE_2`, `main-phase-2`). A Phase 2 comparison must pin the exact repository and commit for each run.

## Decisions so far

- **No architecture or implementation decisions are made by this map.** The six items below are investigations/decisions, not approved changes.
- The Phase 1 evaluation report supplies a useful initial baseline: recommendations fell from 2,038 RPS at zero outgoing swipes to 170 RPS at 20,000; swipe throughput peaked around 1,379 RPS at 16 virtual users on the tested 4-vCPU host; Zipf-distributed hot-profile traffic reduced throughput by 14%; and 1,000 pollers at a 2-second interval generated about 499 reads/s while returning unchanged message pages. These are environment-specific reference points, not SLOs.

## Decision tickets

### 1. Choose the swipe serialization boundary

**Question:** Is the current two-user row lock sufficient for Phase 2, or should mutual-like serialization be narrowed to the unordered user pair?

**Existing implementation:** `SwipeService.swipe` opens a `READ_COMMITTED` transaction, locks both `users` rows in ascending ID order with `PESSIMISTIC_WRITE`, rejects an existing directed swipe, inserts and flushes the swipe, checks for the reverse like, then creates the match. `MatchService.createForMutualLike` inserts the canonical `(min_user_id, max_user_id)` pair and both notifications in the same transaction. Unique constraints cover directed swipe pairs, unordered match pairs, and `(notification user, match, type)`. The integration tests exercise reciprocal likes, duplicate requests, and rollback when match/notification writes fail.

**Risk and quality attribute:** any two swipes sharing either user serialize, even if they are unrelated pairs. This is the known hot-profile bottleneck: Phase 1 measured higher tail latency and a 14% throughput drop under a synthetic Zipf workload. It affects performance efficiency (latency, throughput, resource use). Removing the coarse lock carelessly risks a more serious reliability/correctness failure: concurrent reciprocal likes can each miss the other's uncommitted row and leave mutual likes without a match.

**Approaches to compare:**

- Keep user-row locks and reduce measured work/lock duration. This preserves the simple invariant, but continues to serialize every swipe touching a popular user.
- Serialize on a canonical pair using a PostgreSQL transaction-scoped advisory lock or a dedicated lock row keyed by `(min_user_id, max_user_id)`. This allows A–B and A–C to proceed independently while A–B and B–A coordinate. Advisory-lock key construction/collision behavior or lock-row lifecycle and indexing need explicit design.
- Consider optimistic/constraint-driven writes only with a proven way to re-check mutual likes after concurrent commits. A unique constraint alone cannot guarantee that one of two simultaneous directional inserts observes the other.

**Consistency and concurrency risks:** preserve one swipe per directed pair; exactly one match per unordered pair; both match notifications committed with the match; rollback all three records on a failed create; prevent lost mutual-match creation; avoid deadlocks and retry safely on serialization/deadlock errors. For a pair lock, every code path that creates or repairs matches must use the same canonical lock key. If locks are hashed, collisions may over-serialize unrelated pairs; they must never permit a missed synchronization.

**Benchmark:** reuse notebook S2/S3/S4 with the exact same pinned app commit, host, JVM, PostgreSQL settings, and data seed. Compare uniform and Zipf target distributions at fixed concurrency and at 1/4/16/32/64 clients. Report RPS, p50/p95/p99 by hot/cold target, error rate, PostgreSQL lock waiters and wait duration, deadlocks/retries, and CPU. Extend S3 beyond a small example: many simultaneous reciprocal pairs, duplicate requests, popular targets, and a zero-tolerance invariant audit for duplicate matches, missing matches, orphan matches, duplicate swipes, or missing/duplicate notifications.

### 2. Select a recommendation query and pagination strategy

**Question:** Should Phase 2 retain the ordered anti-join and optimize it, add keyset pagination, or maintain a separate candidate structure?

**Existing implementation:** `UserRepository.findRecommendations` selects users other than the caller for whom no outgoing `Swipe` exists, orders by user ID, and applies the requested limit. `RecommendationService` defaults to 20 and caps at 50. The `swipes` table has a unique index on `(swiper_id, target_id)`, which supports the correlated existence probe. There is no recommendation cursor or persistent candidate queue; every request starts at the lowest user ID. Both `LIKE` and `PASS` exclude a target. Incoming likes remain eligible until the caller swipes back.

**Risk and quality attribute:** with a long history, the database walks past an increasing prefix of already-swiped users before finding enough eligible rows. The Phase 1 report measured 14.69 ms SQL time at 20,000 prior swipes versus 0.18 ms at zero, and 170 versus 2,038 API RPS. This affects performance efficiency (time behavior and database work) and can make recommendation latency grow per user.

**Approaches to compare:**

- First inspect `EXPLAIN (ANALYZE, BUFFERS)` at realistic history sizes and verify the existing unique index is used. Tune SQL/plans or index design only if measurements show an avoidable scan; another index duplicating the current unique key may add write cost without benefit.
- Add keyset pagination on the stable user ID order, with an opaque cursor. This avoids restarting from ID 1, but the cursor semantics must account for filtered runs of swiped IDs, new accounts, exhausted pages, and clients that do not consume a page fully.
- Maintain a precomputed candidate queue only if query/index work remains unacceptable. This can shift work to writes but adds state to refresh, consumes storage, and can serve stale or incorrectly duplicated candidates.

**Consistency and concurrency risks:** don't re-serve an already swiped profile; don't permanently skip an eligible profile after partial consumption or concurrent account creation; keep incoming likes eligible as current behavior requires; make cursor ownership explicit so one user's cursor cannot be used by another; keep ordering deterministic. A stored queue must remain consistent with outgoing swipe writes and deletion/account changes.

**Benchmark:** reuse S1's 50,000-user population and histories H=0/100/1,000/5,000/10,000/20,000. Measure endpoint p50/p95/p99, RPS, SQL execution time, shared blocks read, database CPU per request, and query plan. Add histories beyond 20,000 and cases with sparse eligible candidates, all candidates exhausted, incoming likes, cursor continuation, and concurrent swipe writes. Compare result correctness and cursor progression as well as speed.

### 3. Decide how to protect database capacity across mixed workloads

**Question:** Is the single shared connection pool adequate, and if not, should isolation be by endpoint admission control, separate pools, or pool sizing?

**Existing implementation:** all API paths use the same Spring-managed datasource. The repository has no explicit Hikari pool settings; the benchmark documents Spring Boot's default pool size of 10 and Tomcat's default 200 request threads. Swipe transactions may wait on user locks while occupying database connections; chat sends also hold a match-row lock through the transaction. PostgreSQL is a single service in Compose. The README explicitly identifies swipe pressure starving chat/profile reads as a risk.

**Risk and quality attribute:** a long queue of lock-waiting writes can consume all available connections and raise latency for otherwise unrelated reads. Raising pool size may only move the queue into PostgreSQL, increase memory/scheduling pressure, and exceed the database's useful concurrency. The Phase 1 evaluation itself could not distinguish CPU saturation from the 10-connection pool at the swipe plateau. This affects performance efficiency and availability/fault isolation under load.

**Approaches to compare:**

- Measure first and keep one pool if database wait is not the cause.
- Set an explicit, evidence-based pool size and connection timeout. Larger pools are simple but can overload PostgreSQL; smaller pools enforce backpressure but may leave capacity unused.
- Add application-level bulkheads/admission limits around expensive write paths. This needs clear overload behavior and may trade swipe throughput for bounded chat/read latency.
- Use separate pools only if workload isolation is required and the total configured connections fit the database budget. This adds configuration and can strand capacity in one pool while another is queued.

**Consistency and concurrency risks:** pool isolation must not change transactions or let the swipe write and match/notification writes split across datasources. Define behavior when saturated (bounded wait, timeout, or explicit overload response), prevent retries from multiplying load, and reserve PostgreSQL connections for administration/health. Lock waits count against pool occupancy even when SQL is not actively consuming CPU.

**Benchmark:** extend S6 into a mixed workload containing recommendation reads, swipes (uniform and hot-target), chat reads, chat sends, match listing, and notifications at stated proportions. Sweep concurrency and candidate pool/bulkhead settings on the same fixed hardware. Report per-endpoint and overall RPS/p95/p99, errors/timeouts, Hikari active/idle/pending and acquisition time, PostgreSQL active sessions/lock waits/CPU, JVM CPU, and cross-workload tail-latency impact. Include overload bursts and verify recovery after the burst.

### 4. Choose how chat clients discover new messages

**Question:** Should chat remain on polling, use conditional/cursor polling, or use a push stream with polling as recovery?

**Existing implementation:** `ChatService.list` reads the newest 1–50 messages (20 by default) ordered by descending ID, fetches one extra row, and uses `before` for older history. `Message` has a `(match_id, id)` index. The latest-page request has no `after`/since cursor or unchanged response; polling returns the same recent messages again when no new message exists. `ChatService.send` locks the match row, verifies membership and active state, then inserts the message. `heartlink/docs/chat.md` says a repeated POST creates another message and that chat currently has no idempotency key or real-time delivery.

**Risk and quality attribute:** database reads and payloads grow with the number of open chats even when no message arrives. The Phase 1 report's synthetic 1,000 pollers at 2-second intervals made about 499 requests/s and re-read 20 old messages each time. This affects performance efficiency (database/network resource use) and, depending on the target, responsiveness.

**Approaches to compare:**

- Keep polling and reduce duplicate work with an `after` cursor, conditional request/ETag, or longer interval/backoff. This keeps operations simple and recovery behavior clear, but still creates periodic requests and adds client cursor semantics.
- Reuse SSE for new-message hints/events and have clients fetch missed messages from PostgreSQL after reconnect. This reduces empty reads and can improve delivery latency, but `NotificationStream` currently stores connections in process memory and is single-instance; event delivery is best-effort and there is no replay mechanism. A local single-node design needs no message broker.
- Use longer polling if push is not worth connection management. This trades server request volume against message delivery delay.

**Consistency and concurrency risks:** commit the message before emitting any event; never let a failed/lost event lose the durable message; reconnect and duplicate events must not duplicate client-visible messages; handle concurrent sends with stable message IDs/cursors; retain active-match authorization and cancellation semantics. If a later deployment has multiple app instances, an in-memory emitter map only reaches clients connected to the instance that received the event. Decide whether that deployment is in scope before adding cross-instance coordination.

**Benchmark:** reuse S7c/S7e at message histories 0/1,000/10,000 and 200/1,000 pollers at 2 seconds, plus a realistic arrival rate. Compare polling, cursor/conditional polling, and any SSE prototype on requests/s, rows and bytes returned, DB/JVM CPU, pool wait, p95/p99 message visibility delay, open connections and memory, disconnect/reconnect recovery, and duplicate/missed message counts. S6 must include chat to measure interference with swipes and recommendations.

### 5. Define retry and idempotency semantics for writes

**Question:** Which write endpoints need replayable success after a lost response, and what key/retention semantics should clients and the server use?

**Existing implementation:** a swipe retry for the same directed pair returns `409 ALREADY_SWIPED`, even when the first request committed. User-pair locks and the unique swipe constraint prevent duplicate swipes; match and notification uniqueness constraints protect those records. Swipe, match, and notifications are transactionally atomic. Chat POST has no idempotency key, so a retried send can insert a second message. Logout is documented/tested as idempotent, and refresh-token rotation is not equivalent to replaying a business write.

**Risk and quality attribute:** a client that loses the response cannot distinguish a committed swipe from a request that never committed; chat retries may visibly duplicate a message. The data is protected against several duplicate rows, but the API does not replay the original successful result. This affects reliability (safe recovery from transient failures) and user-visible correctness.

**Approaches to compare:**

- Give swipe retries natural idempotent semantics: return the original swipe result for a matching target/action and reject a different action. The handler must also define the original response's `matched` state if the reciprocal swipe/match happened after the first response.
- Add an idempotency key scoped to user and operation, persist the request fingerprint and response with the business write, and return the stored response for the same key. Reject reuse with a different payload. This generalizes to chat but needs storage, expiration/cleanup, and an API/client contract.
- Apply keys only to chat or swipe if only one endpoint has a demonstrated retry need. This limits schema/contract scope but leaves other write paths with their existing behavior.

**Consistency and concurrency risks:** atomically commit the key/result with the swipe/message and match/notification effects; simultaneous requests with the same key must converge to one result; different payloads under one key must not silently alias; key retention must outlast the expected retry window; key reuse after expiry must be explicit. Avoid returning a stale `matched=false` response if the public contract promises the current match state, and avoid disclosing another user's operation result.

**Benchmark:** correctness-first fault injection: commit a swipe/message then drop the HTTP response and retry; also race identical keys, race different payloads under one key, retry after expiry, and retry after the reciprocal swipe. Assert exactly one business row and consistent replayed response. Then measure added write latency, table/index growth and cleanup cost, RPS and pool usage for keyed versus unkeyed requests. Include a reconnecting client retry burst.

### 6. Set abuse controls and rate limits

**Question:** Which endpoints need which per-user/IP limits, and where should counters live for the deployment model?

**Existing implementation:** no request rate limiter or quota is present. JWT authenticates API users; validation enforces request shape and size, and database constraints prevent duplicate swipes. These controls do not limit a valid user or bot from making many distinct swipe/message requests. The README names spam/bot prevention as a Phase 2 concern.

**Risk and quality attribute:** one client can consume shared app threads and database capacity or spam recipients. This affects availability/performance efficiency and, for messaging, abuse prevention/security.

**Approaches to compare:**

- In-process per-user token buckets are dependency-free and fit one instance, but state resets on restart and limits multiply across instances.
- PostgreSQL-backed counters or a quota table can coordinate a small deployment without Redis, but every request adds database writes/contention and can worsen the capacity problem being controlled.
- An edge/gateway limit can protect the app before authentication/database work, but no gateway is established by this repository; don't assume one exists. It also needs careful trusted-client-IP handling. A layered approach may be justified only by a real multi-instance/deployment requirement.

**Consistency and concurrency risks:** define whether the limit is per account, IP, endpoint, or combination; ensure concurrent requests cannot overspend a strict quota unintentionally; don't trust spoofable forwarded headers; distinguish authentication failures from rate limiting; return documented `429` and `Retry-After`; avoid locking out ordinary bursts or shared networks. Rate limits are not a substitute for moderation or behavioral bot detection.

**Benchmark:** test normal traffic below the threshold, a burst at/above threshold, sustained overload, and many users distributed across limits. Measure accepted/rejected RPS, p95/p99 overhead, counter-store writes/lock waits, memory use, and recovery/refill behavior. Assert only intended callers are limited, limits survive the chosen concurrency/restart model, and valid traffic to chat/read endpoints remains within agreed latency when swipe traffic is abusive.

## Not yet specified

These are the first questions to settle before choosing implementations:

1. What are the Phase 2 success targets for each endpoint: p95/p99 latency, throughput, error/overload rate, message delivery delay, and maximum database/app resource use?
2. What production-like workload should be modeled: active users, swipe history distribution, hot-profile skew, open chats, chat message rate, retries, and mixed endpoint proportions?
3. Is Phase 2 required to run one app instance only, or must any choice work across multiple app instances? What PostgreSQL connection budget and deployment limits apply?
4. What recommendation pagination behavior can clients support, and should new accounts appear in an already-started recommendation sequence?
5. What is the required chat delivery contract: polling interval, push requirement, offline replay expectation, maximum event delay, and client support for SSE reconnect/cursors?
6. Should an identical swipe retry return the original response or the current relationship state? Will clients provide an idempotency key? What retry window and key retention are required?
7. What are the quotas and burst allowances for swipes, messages, login/refresh, and other APIs? Should limits be per account, per IP, or both, and what behavior is acceptable for shared IPs?
8. Which baseline commit and repeatable benchmark host are authoritative? The existing Phase 1 report cites commit `b7fd0cb`; the notebook currently defaults to a different repository/branch and has no pinned ref.

## Out of scope

- Implementing any code or changing database schema in this planning pass.
- Assuming Redis, Kafka, microservices, or a gateway are required.
- Changing product behavior (recommendation ranking, match rules, message features, moderation policy) except where a decision above explicitly needs a contract from product owners.
- Treating the synthetic Phase 1 results as production SLOs or representative traffic without validating the workload.

## Source guide

- Phase 1 requirements and pain points: `README.md`, especially the architecture/concurrency section and Phase 2 table.
- Schema evolution diagrams: `heartlink/docs/Database-v1.0.pdf` and `heartlink/docs/Database-v1.1.pdf`; entity constraints/indexes in `heartlink/src/main/java/com/example/heartlink/entity/` are the executable mapping.
- Phase 1 measurements and limitations: `heartlink/docs/Evaluation-Phase1-v1.0.pdf` (11 pages; synthetic Kaggle CPU workloads and fixed environment).
- Chat behavior and known polling/retry limitation: `heartlink/docs/chat.md`.
- Repeatable workload harness: `heartlink/benchmark/heartlink_kaggle_bench.ipynb` (S1–S7, including correctness, hot-profile, mixed-session, SSE, and chat scenarios; see reproducibility gap in Notes).
- Core paths: `SwipeService`, `MatchService`, `RecommendationService`, `ChatService`, `NotificationService`, `NotificationStream`; query paths in `UserRepository`, `SwipeRepository`, `MatchRepository`, and `MessageRepository`.
- Correctness coverage: `heartlink/src/test/java/com/example/heartlink/Phase1ApiTests.java`, `SwipeServiceTests.java`, and `RecommendationServiceTests.java`. Existing tests cover reciprocal/duplicate swipe races and transactional rollback; they do not yet establish performance targets or exercise mixed-load pool fairness.
