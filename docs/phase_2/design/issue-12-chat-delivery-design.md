# Heartlink Phase 2 — Technical Design: Chat Delivery and Read Strategy (Issue #12)

**Status:** Phase 2 Technical Design — **PROVISIONAL ENGINEERING DECISION** (pending Issue #18 Kaggle benchmark validation).
**Issue:** [#12 — `[Performance] Implement the measured chat delivery/read strategy`](https://github.com/cnf166/HEART_LINK_PHASE_2/issues/12)
**Base branch & SHA:** `main-phase-2` @ `d374cacd149aa435c4a3965839ea417235f53bb2` (PR #31 merged)
**Upstream design & handoff:** [Issue #11 Design](../benchmark/issue-11-chat-delivery-design.md) · [Issue #11 Execution Handoff](../benchmark/issue-11-execution-handoff.md) · [GLOSSARY.md](../../../GLOSSARY.md)
**ADRs:** [0001-chat-delivery-sse-hints-with-postgres-cursor.md](../../adr/0001-chat-delivery-sse-hints-with-postgres-cursor.md) · [0002-servlet-non-blocking-sse-transport.md](../../adr/0002-servlet-non-blocking-sse-transport.md)

> [!WARNING]
> **Evidence Limitation — Provisional Engineering Decision (Not Benchmark-Supported):**
> Issue #11 is closed and its experimental implementation was merged via PR #31, **but the full Kaggle performance matrix was never executed.** No raw 4-vCPU / 32-GB Kaggle measurements exist for Option A, Option B, or Option C. This design records a **provisional engineering decision** grounded in architecture, verified SQL execution paths, and codebase inspection. **No performance target** (including Message Visibility Latency p95 ≤ 2 s, idle DB reads ≤ 100 reads/s per 1,000 chats, CPU/memory headroom, or mixed-load recommendation/swipe impact) **is claimed as measured or passed.** Empirical confirmation remains gated on Issue #18.

---

## 1. Current Architecture, Repository Scope, and Issue #11 Assessment

### 1.1 Repository Scope (Backend-Only Contract)

Inspection of the repository confirms **no frontend or mobile client implementation exists** in `cnf166/HEART_LINK_PHASE_2`. The repository contains:
- The single-instance Java 21 / Spring Boot 4.1.1 / PostgreSQL 16 backend under `heartlink/`.
- API specifications and docs: [openapi.yaml](../../../heartlink/openapi.yaml) and [chat.md](../../../heartlink/docs/chat.md).
- Python and k6 benchmark drivers under `heartlink/benchmark/`.

Issue #12 therefore delivers the **production backend HTTP/SSE interface, hardened SSE delivery module, feature-flag and rollback controls, OpenAPI/documentation updates, automated PostgreSQL 16 + SSE test suites, and ADR**. Client-side **Reconnect Recovery**, **Client-Visible Deduplication**, and polling fallback are specified here as the normative client contract and verified against the backend by automated integration tests and the async benchmark driver.

### 1.2 Current Production and Issue #11 Modules on `main-phase-2` (`d374cac`)

| File | Current Role | Key Facts Verified in Code |
|---|---|---|
| [ChatController.java](../../../heartlink/src/main/java/com/example/heartlink/chat/ChatController.java) | Production HTTP adapter (`/api/v1/matches/{matchId}/messages`) | `POST` rate-limited via `@RateLimited(RateLimitAction.SEND_MESSAGE)`. `GET` supports only **Backward Cursor** (`before`, `limit`), returning `MessagePageResponse(items, next_before)`. |
| [ChatService.java](../../../heartlink/src/main/java/com/example/heartlink/chat/ChatService.java) | Core chat business module | `send()` locks match with `PESSIMISTIC_WRITE` (`findByIdForMessage`), inserts immutable `Message`, and publishes `MessageCreated(matchId, messageId, recipientId)`. `listExperimental()` already implements pure PostgreSQL **Forward Cursor** (`after >= 0`, ascending IDs, `next_after`) and rejects simultaneous `before` + `after`. |
| [Message.java](../../../heartlink/src/main/java/com/example/heartlink/entity/Message.java) & [MessageRepository.java](../../../heartlink/src/main/java/com/example/heartlink/repository/MessageRepository.java) | Durable storage & query adapter | Composite index `idx_messages_match_id (match_id, id)`. Repository already exposes `findByMatchIdOrderByIdDesc`, `findByMatchIdAndIdLessThanOrderByIdDesc`, and `findByMatchIdAndIdGreaterThanOrderByIdAsc`. |
| [ChatExperimentController.java](../../../heartlink/src/main/java/com/example/heartlink/chat/experimental/ChatExperimentController.java), [ChatExperimentStreamController.java](../../../heartlink/src/main/java/com/example/heartlink/chat/experimental/ChatExperimentStreamController.java), [ChatHintStream.java](../../../heartlink/src/main/java/com/example/heartlink/chat/experimental/ChatHintStream.java) | Issue #11 experimental modules (`app.chat-experiment.mode=disabled`) | Default-off. When enabled, exposes `/api/v1/experimental/matches/{matchId}/messages` and `/api/v1/experimental/chat/stream`. Commit `3aa9ffe` fixed emitter completion on shutdown under lock contention. |
| [NotificationStream.java](../../../heartlink/src/main/java/com/example/heartlink/notification/NotificationStream.java) & [NotificationController.java](../../../heartlink/src/main/java/com/example/heartlink/notification/NotificationController.java) | Match-creation SSE (`GET /api/v1/notifications/stream`) | Independent `match.created` stream. Explicitly documents multi-device support and JWT-expiration termination. Remains untouched by Issue #12. |
| [DatabaseAdmissionInterceptor.java](../../../heartlink/src/main/java/com/example/heartlink/common/admission/DatabaseAdmissionInterceptor.java) | Overload admission guard | Implements `AsyncHandlerInterceptor`; releases the DB admission lease in `afterConcurrentHandlingStarted()` so long-lived SSE connections do **not** occupy DB admission slots. |
| [RateLimitConfig.java](../../../heartlink/src/main/java/com/example/heartlink/common/ratelimit/RateLimitConfig.java) | In-memory write rate limiter | Intercepts only `/api/v1/swipes` and `POST /api/v1/matches/*/messages` (`SEND_MESSAGE`). `GET /messages` and SSE endpoints are not write-rate-limited. |

### 1.3 Production Gaps Found in the Issue #11 `ChatHintStream` Prototype

Challenging Option C against the actual [ChatHintStream.java](../../../heartlink/src/main/java/com/example/heartlink/chat/experimental/ChatHintStream.java) implementation reveals five concrete gaps that must be addressed before production promotion:

1. **Shared 2-thread blocking dispatcher (head-of-line blocking):** `ChatHintStream` uses `sseDispatchThreads=2` sharing a single 4,096-entry `LinkedBlockingQueue`. Because `SseEmitter.send()` performs blocking Servlet I/O while holding `connection.sendLock`, **two stalled clients can block both threads**, causing the shared queue to fill and dropping **SSE Hints** for all healthy **Members**.
2. **Unbounded connection growth:** `connections` has neither a per-**Member** cap nor a global instance cap. Reconnect storms or abusive clients can exhaust Tomcat's `maxConnections=8192` table or JVM heap.
3. **Recipient-only fanout breaks multi-device symmetry:** `MessageCreated` carries only `recipientUserId`, so a **Member** logged in on two tabs/devices does not receive a live hint on their second device when sending from their first device (inconsistent with `NotificationController`'s multi-device contract).
4. **No explicit rollback HTTP contract:** `@ConditionalOnProperty` removes the controller bean when disabled, causing Spring MVC to return a generic `404 Not Found` rather than an intentional degradable signal (`503` + `Retry-After`) telling clients to fall back to polling.
5. **Existing Issue #11 isolation test coupling:** [ChatExperimentDisabledTests.java](../../../heartlink/src/test/java/com/example/heartlink/chat/experimental/ChatExperimentDisabledTests.java#L91) currently asserts `jsonPath("$.next_after").doesNotExist()` on `GET /api/v1/matches/{matchId}/messages`. Promoting `next_after` as a consistently serialized nullable field requires updating that test expectation while keeping experimental routes unregistered by default.

---

## 2. Strategy Evaluation, Verified SQL Cost, and Provisional Selection

### 2.1 Verified SQL Execution Path (Code Inspection)

Inspecting [ChatService.java](../../../heartlink/src/main/java/com/example/heartlink/chat/ChatService.java), [Match.java](../../../heartlink/src/main/java/com/example/heartlink/entity/Match.java), [Message.java](../../../heartlink/src/main/java/com/example/heartlink/entity/Message.java), [MessageResponse.java](../../../heartlink/src/main/java/com/example/heartlink/chat/dto/MessageResponse.java), and [application.properties](../../../heartlink/src/main/resources/application.properties) (`spring.jpa.open-in-view=false`, `FetchType.LAZY` on `Match.userA`, `Match.userB`, `Message.match`, and `Message.sender`) establishes the exact per-request SQL statements:

1. **Every `GET /api/v1/matches/{matchId}/messages` call** (whether Option A `before == null` or Option B `after != null`) opens **1 read-only transaction** (1 HikariCP checkout) and executes **3 SQL `SELECT` statements**:
   - **SQL #1:** `users.existsById(userId)` — 1 PK index lookup on `users`.
   - **SQL #2:** `matches.findById(matchId)` — 1 PK index lookup on `matches` (`match.getUserA().getId()` and `match.getUserB().getId()` read FK identifiers from LAZY proxies without additional queries).
   - **SQL #3:** Message range scan on composite index `idx_messages_match_id (match_id, id)`:
     - Option A (`before == null`): `WHERE match_id = ? ORDER BY id DESC FETCH FIRST (limit + 1) ROWS ONLY` — reads up to 21 rows (serializes 20) even when no new message exists.
     - Option B (`after != null`): `WHERE match_id = ? AND id > ? ORDER BY id ASC FETCH FIRST (limit + 1) ROWS ONLY` — reads 0 message rows when idle, **but still executes all 3 SQL `SELECT` statements and checks out a HikariCP connection**.
   - `MessageResponse.from(message)` calls `message.getSender().getId()` on the LAZY `User` proxy (FK column already hydrated on `messages`), causing **0 N+1 queries**.
2. **Every `GET /api/v1/chat/stream` subscribe call** opens **1 short read-only transaction** executing **1 SQL `SELECT`** (`users.existsById(userId)`) once when the stream opens (bounded by JWT lifetime, default `3600 s`), then releases the DB connection and admission lease before entering Servlet async streaming. While connected and idle, **0 SQL `SELECT` statements** execute (only 15 s in-memory SSE `:heartbeat` comment frames).

### 2.2 Analytical Idle-Load Estimates (1,000 Idle Chats at 2.0 s Poll Interval)

> [!NOTE]
> All figures below are **analytical estimates** derived from the verified SQL execution path above — **not measured benchmark results**.

| Metric (1,000 idle chats, 2.0 s interval) | Option A: Existing Polling (`before=null`, `limit=20`, $H \ge 21$) | Option B: Pure PostgreSQL Forward Cursor (`after=last_id`) | Option C: Chat Hint Stream + Forward Cursor (connected, idle) | Option C Degraded / Safety-Net Poll (60 s interval if enabled) |
|---|---|---|---|---|
| **Logical HTTP polls / s** *(estimate)* | ~500 req/s | ~500 req/s | **0 req/s** | ~16.7 req/s |
| **Read-only DB transactions / s** *(estimate)* | ~500 tx/s | ~500 tx/s | **0 tx/s** *(+ ~0.28/s amortized subscribe auth at 3,600 s JWT)* | ~16.7 tx/s |
| **Total SQL `SELECT` statements / s** *(estimate)* | **~1,500 SQL/s** (500 `users` + 500 `matches` + 500 `messages`) | **~1,500 SQL/s** (500 `users` + 500 `matches` + 500 `messages`) | **0 SQL/s** *(+ ~0.28/s amortized subscribe auth)* | ~50 SQL/s |
| **Message rows fetched / s** *(estimate)* | Up to ~10,500 rows/s (10,000 serialized) | 0 message rows/s *(still 1,000 PK lookups/s on `users`+`matches` + 500 index probes)* | **0 rows/s** | 0 message rows/s |
| **Comparison vs `≤ 100 idle DB reads/s per 1,000 chats`** *(analytical only)* | Exceeds by **5×** (logical) / **15×** (SQL statements) | Exceeds by **5×** (logical) / **15×** (SQL statements) | Analytically compatible *(unmeasured; must be verified under Issue #18)* | Analytically below 100/s *(unmeasured)* |

### 2.3 Multi-Dimensional Trade-off Evaluation

| Dimension | Option A: Existing Polling | Option B: Pure PostgreSQL Cursor Polling | Option C: Chat Hint Stream + Forward Cursor *(Provisional Selection)* |
|---|---|---|---|
| **Idle database load** | High (~500 logical polls/s, ~1,500 SQL/s, ~10,500 message rows/s per 1,000 chats). | Still high (~500 logical polls/s, ~1,500 SQL/s per 1,000 chats); reduces row payload only. | Analytically ~0 idle DB reads/s while connected; DB reads occur only on active messages, subscribe auth, and reconnect catch-up. |
| **Message visibility** | Bounded by poll interval (~0–2 s + HTTP/DB latency); never faster than polling cadence. | Same polling-interval floor (~0–2 s + HTTP/DB latency). | `AFTER_COMMIT` push hint + 1 indexed `after` fetch; avoids waiting for the next 2 s tick when connected. *(Actual p95 unmeasured.)* |
| **DB & JVM resource use** | Heavy PostgreSQL CPU, HikariCP contention, JSON serialization GC churn on unchanged history. | Lower JSON/row I/O than Option A, but identical HikariCP & PostgreSQL statement/auth overhead. | Trades periodic DB/HikariCP load for steady JVM heap + socket FDs + heartbeat timers. *(Actual CPU/heap unmeasured.)* |
| **Open connection cost** | Short-lived HTTP connections only. | Short-lived HTTP connections only. | 1 long-lived HTTP/SSE connection per connected device (bounded by per-Member cap `5` and global cap `2000`, well below Tomcat `maxConnections=8192`). |
| **Slow-client behavior** | Isolated per short request; Tomcat write timeout bounds each request. | Isolated per short request. | **Highest risk area:** `SseEmitter.send()` uses blocking Servlet I/O; requires per-connection coalescing, single-inflight scheduling, stalled-send watchdog, and eviction (§5). |
| **Reconnect reliability** | Stateless; repeating `GET` refreshes latest page (can still miss > `limit` messages during long burst). | Complete catch-up via `after` cursor without skipping. | Identical completeness to Option B because **SSE Hints** are non-durable and **Reconnect Recovery** always reads PostgreSQL via per-match **Forward Cursor**. |
| **Single-instance limitations** | Scales horizontally with zero server state. | Scales horizontally with zero server state. | **Single-instance only:** in-memory connection registry cannot fan out hints across multiple JVMs (explicitly within Phase 2 scope; Redis/brokers out of scope). |
| **Operational complexity** | Lowest. | Low (additive cursor only). | Moderate (SSE lifecycle, connection caps, watchdog, reverse-proxy buffering headers, `503` rollback switch). |

### 2.4 Provisional Decision Rationale

**Provisionally select Option C** (**Chat Hint Stream** emitting ephemeral `{match_id, message_id}` **SSE Hints** after commit + PostgreSQL **Forward Cursor** catch-up + polling fallback):
- Option A and Option B both analytically generate **~500 logical polls/s (~1,500 SQL `SELECT`s/s)** per 1,000 idle chats at a 2-second interval, structurally missing the `≤ 100 idle DB reads/s per 1,000 chats` goal regardless of whether zero message rows are returned.
- Option C subsumes Option B's PostgreSQL **Forward Cursor** as the single durable catch-up and degraded fallback mechanism, preserving PostgreSQL as the sole source of truth while eliminating steady-state idle polling reads.
- Because the Kaggle benchmark matrix has not yet run, this decision is **provisional**, ships behind **`CHAT_DELIVERY_SSE_ENABLED=false` by default**, and remains reversible via configuration with zero schema or client-breaking changes.

---

## 3. Deep-Module Architecture and Seams (`/codebase-design`)

Following `/codebase-design`, production chat delivery logic is concentrated behind narrow **Interfaces** at explicit **Seams**, while Issue #11's experimental package remains isolated and untouched through Issue #18.

```text
heartlink/src/main/java/com/example/heartlink/chat/
├── ChatController.java                        # HTTP Adapter: POST/GET /api/v1/matches/{matchId}/messages (before & after)
├── ChatService.java                           # Core Business Module: auth, PESSIMISTIC_WRITE send, backward/forward queries
├── dto/
│   ├── MessagePageResponse.java               # (items, next_before, next_after) — additive nullable next_after
│   ├── MessageResponse.java                   # (id, sender_id, content, created_at)
│   └── SendMessageRequest.java                # (content)
├── delivery/                                  # NEW Issue #12 production delivery package (app.chat-delivery.*)
│   ├── ChatDeliveryProperties.java            # Immutable @ConfigurationProperties("app.chat-delivery") + startup validation
│   ├── ChatDeliveryConfig.java                # Wiring Module + startup conflict guard against app.chat-experiment.mode=sse
│   ├── ChatMessageCommitted.java              # Domain event: (matchId, messageId, senderUserId, recipientUserId)
│   ├── ChatStreamController.java              # HTTP Adapter: GET /api/v1/chat/stream (503 CHAT_STREAM_DISABLED when off)
│   ├── ChatStreamRegistry.java                # DEEP MODULE: per-member/global caps, coalescing, non-blocking drain, watchdog
│   ├── NonBlockingStreamChannel.java          # Internal Seam (2 adapters: Servlet 6 WriteListener + controllable test fake)
│   └── ServletNonBlockingStreamChannel.java   # Servlet 6 AsyncContext + ServletOutputStream.setWriteListener + AsyncListener
└── experimental/                              # Issue #11 package UNCHANGED (app.chat-experiment.mode=disabled by default)
    ├── ChatExperimentConfig.java
    ├── ChatExperimentController.java
    ├── ChatExperimentProperties.java
    ├── ChatExperimentStreamController.java
    ├── ChatHintStream.java
    ├── ExperimentalMessagePageResponse.java
    └── MessageCreated.java
```

### 3.1 Module, Interface, Seam, and Adapter Inventory

| Module | Role | Interface & Hidden Implementation |
|---|---|---|
| `ChatStreamRegistry` | **Deep Module** | **Interface:** `void subscribe(long userId, Instant expiresAt, Supplier<NonBlockingStreamChannel> channelSupplier)`, `void onMessageCommitted(ChatMessageCommitted event)`, `void heartbeatAndSweep()`, `void shutdown()`, plus read-only diagnostics (`activeConnectionCount()`, `evictedOverflowCount()`, `evictedStalledCount()`, `evictedCapacityCount()`). **Implementation hides:** per-**Member** FIFO oldest-connection eviction, global open-socket capacity guard (`openSocketCount`), per-connection bounded coalescing map, non-blocking `isReady()` drain with per-callback write budget, overflow resync-close, stalled-connection watchdog, and JWT-expiry closure. |
| `NonBlockingStreamChannel` | **Seam** (Internal) | Minimal non-blocking transport interface (`start(Callbacks, long timeoutMs)`, `isReady()`, `write(byte[])`, `flush()`, `complete(boolean backpressured)`, `scheduleContinuation(Runnable)`). **Two real Adapters:** (1) `ServletNonBlockingStreamChannel` wrapping Servlet 6 `AsyncContext` + `ServletOutputStream.setWriteListener()` + `AsyncListener`; (2) controllable fake output-stream adapter for deterministic unit tests simulating backpressured (`isReady() == false`) slow clients, lost-wakeup races, and overflow. |
| `Clock` & `LongSupplier` (`nanoTimeSource`) | **Seams** | Existing `Clock` bean for JWT expiry checks; monotonic `LongSupplier` (`System::nanoTime` in production, fake monotonic clock in tests) for backpressure stall tracking immune to wall-clock jumps. |
| `ChatStreamController` | **Adapter** (HTTP Seam) | Always mapped at `GET /api/v1/chat/stream`. Checks `properties.sseEnabled()` first: when `false`, writes `503 Service Unavailable` (`CHAT_STREAM_DISABLED` + `Retry-After`) without touching PostgreSQL; when `true`, validates active user via `chat.requireActiveUser(userId)`, starts `AsyncContext`, registers `ServletNonBlockingStreamChannel`, and returns `void` (so `DatabaseAdmissionInterceptor.afterCompletion()` releases the DB admission lease immediately). |
| `ChatController` | **Adapter** (HTTP Seam) | Extended additively on `GET /api/v1/matches/{matchId}/messages` with optional `@RequestParam(required = false) Long after`, delegating to `ChatService.list(userId, matchId, limit, before, after)`. |
| `ChatDeliveryProperties` & `ChatDeliveryConfig` | **Configuration & Wiring Modules** | Binds `app.chat-delivery.*` with eager startup bounds validation. Enforces the **mutual-exclusion startup guard**: refuses startup (`IllegalStateException`) if `app.chat-delivery.sse-enabled=true` AND `app.chat-experiment.mode=sse` are simultaneously active. |

**Deletion test:** Deleting `ChatStreamRegistry` forces connection-cap eviction, per-connection hint coalescing, non-blocking `isReady()` write-budget drainage, overflow resync-close, stalled-connection eviction, and lifecycle cleanup across controllers and listeners. Keeping `NonBlockingStreamChannel` internal (package-private) avoids leaking Servlet transport types outside `chat.delivery` while making multi-slow-client backpressure tests 100% deterministic.

### 3.2 Preventing Duplicate Hint Publication Across Production and Experimental Modes

- `ChatService.send()` publishes `ChatMessageCommitted(matchId, messageId, senderId, recipientId)` inside the `@Transactional` method.
- To preserve Issue #11 experimental behavior intact (`ChatHintStream` listens to `MessageCreated`), `ChatService.send()` publishes `MessageCreated` **only** when `ChatExperimentProperties.mode() == Mode.SSE` (or `ChatHintStream` subscribes to `MessageCreated` while `ChatStreamRegistry` subscribes to `ChatMessageCommitted`), **and** `ChatDeliveryConfig` fails fast on startup if `app.chat-delivery.sse-enabled=true` while `app.chat-experiment.mode=sse`.
- Result: Under every valid configuration, at most **one** SSE delivery module exists in the JVM, guaranteeing zero duplicate hint publications and zero duplicate streaming registries.

---

## 4. Production HTTP and SSE Interface Contract

### 4.1 Message Retrieval: `GET /api/v1/matches/{matchId}/messages`

Promotes the exact **Forward Cursor** semantics verified in [ChatService.java](../../../heartlink/src/main/java/com/example/heartlink/chat/ChatService.java#L65-L84) and [ChatCursorApiTests.java](../../../heartlink/src/test/java/com/example/heartlink/chat/experimental/ChatCursorApiTests.java) onto the production endpoint while preserving **Backward Cursor** semantics unchanged.

**Query parameters:**

| Parameter | Type | Default | Rules |
|---|---|---|---|
| `limit` | `int` | `20` | `1 <= limit <= 50`; otherwise `400 VALIDATION_ERROR`. |
| `before` | `Long` (optional) | `null` | `before >= 1`; mutually exclusive with `after`. |
| `after` | `Long` (optional) | `null` | `after >= 0` (`after=0` uniformly bootstraps empty matches $H = 0$ and full forward sweeps); mutually exclusive with `before`. |

**Exact cursor semantics (verified against Issue #11 implementation):**

| Request Mode | SQL Query & Ordering | Lookahead | `next_before` | `next_after` |
|---|---|---|---|---|
| **Initial / legacy refresh** (`before == null`, `after == null`) | `WHERE match_id = ? ORDER BY id DESC` (`limit + 1` rows) | `rows.size() > limit` | `items.getLast().id()` if more older rows exist, else `null` | `null` |
| **Backward history page** (`before >= 1`, `after == null`) | `WHERE match_id = ? AND id < :before ORDER BY id DESC` (`limit + 1` rows) | `rows.size() > limit` | `items.getLast().id()` if more older rows exist, else `null` | `null` |
| **Forward catch-up page** (`after >= 0`, `before == null`) | `WHERE match_id = ? AND id > :after ORDER BY id ASC` (`limit + 1` rows) | `rows.size() > limit` | `null` | `items.getLast().id()` if more newer rows exist, else `null` |
| **Both specified** (`before != null && after != null`) | *None (rejected before DB)* | — | HTTP `400 VALIDATION_ERROR` (`"Cannot specify both before and after cursors"`) | — |

**Response body (`200 OK`, `MessagePageResponse`):**

```json
{
  "items": [
    {
      "id": 125,
      "sender_id": 1,
      "content": "Hello!",
      "created_at": "2026-12-21T00:00:00Z"
    }
  ],
  "next_before": null,
  "next_after": 125
}
```

- `next_after` is **always serialized** as a nullable JSON field (`null` on backward pages and on the final forward page), preserving exact parity with Issue #11's `ExperimentalMessagePageResponse`.
- Existing `before`-only clients continue reading `items` and `next_before` unchanged (additive JSON field).
- Error responses remain unchanged: `400 VALIDATION_ERROR`, `401 UNAUTHENTICATED` / `USER_NOT_FOUND`, `403 MATCH_FORBIDDEN`, `404 MATCH_NOT_FOUND` (including cancelled matches).

### 4.2 Production Chat Hint Stream: `GET /api/v1/chat/stream`

- **Auth:** `Authorization: Bearer <access_token>` (same `JwtAuthFilter` as `/api/v1/notifications/stream`).
- **Response headers (`200 OK`):**
  - `Content-Type: text/event-stream`
  - `Cache-Control: no-cache, no-transform`
  - `X-Accel-Buffering: no`
- **Stream lifecycle & frames:**
  1. **On connect:** Server emits initial SSE comment `:connected` with `retry: 3000`.
  2. **On committed message (`AFTER_COMMIT`):** Server emits an ephemeral **SSE Hint** to active streams of **both** participants (`senderUserId` and `recipientUserId`):
     ```text
     id: 125
     event: message.created
     data: {"match_id":42,"message_id":125}
     ```
     - **No message body, sender text, or PII** is ever placed in the SSE frame.
     - Event ID is the stable committed `message.id` (for observability/debugging only — **not** a server-side replay token).
  3. **Heartbeat:** Every `15000 ms` (configurable), server emits comment `:heartbeat` to keep proxies open and detect dead TCP sockets.
  4. **JWT expiration:** `AsyncContext` timeout is set to `Duration.between(clock.instant(), expiresAt).toMillis()`; expired tokens fail immediately (`401 UNAUTHENTICATED`), and active connections close when `clock.instant() >= expiresAt`.
  5. **Server does not replay on `Last-Event-ID`:** Any `Last-Event-ID` header sent on reconnect is ignored by the server; **Reconnect Recovery** always queries PostgreSQL per active match using each match's **Forward Cursor**.

**Error / Degradation Responses on `GET /api/v1/chat/stream`:**

| Condition | HTTP Status | Error Code (`ApiError`) | Headers | Client Action |
|---|---|---|---|---|
| `app.chat-delivery.sse-enabled=false` | `503 Service Unavailable` | `CHAT_STREAM_DISABLED` | `Retry-After: 60` (configurable) | Switch to polling fallback (`after` cursor; or `before` for legacy clients); retry stream probe no sooner than `Retry-After`. |
| Global cap (`maxTotalConnections`) reached | `503 Service Unavailable` | `SERVICE_BUSY` | `Retry-After: 5` | Fall back to polling temporarily; reconnect with jitter after `Retry-After`. |
| Missing/expired/invalid JWT or deleted user | `401 Unauthorized` | `UNAUTHENTICATED` / `USER_NOT_FOUND` | — | Refresh JWT via `/api/v1/auth/refresh`, then reconnect and run **Reconnect Recovery**. |
| `DatabaseAdmission` saturated during subscribe | `503 Service Unavailable` | `SERVICE_BUSY` | `Retry-After: 1` | Back off and retry subscribe; fall back to polling if repeated. |

### 4.3 Documentation Updates Required During Issue #12 Implementation

- [heartlink/openapi.yaml](../../../heartlink/openapi.yaml): Document optional `after` parameter, `next_after` field on `MessagePageResponse`, `400` mutual exclusion, and new `GET /api/v1/chat/stream` endpoint with `200`, `401`, and `503` (`CHAT_STREAM_DISABLED` / `SERVICE_BUSY`) responses.
- [heartlink/docs/chat.md](../../../heartlink/docs/chat.md): Document forward-cursor catch-up, `/api/v1/chat/stream` pure-hint protocol, multi-device behavior, reconnect recovery, and polling fallback.

---

## 5. Production Hardening: Connection Caps, Slow-Client Design, and Remaining Limitations

### 5.1 Configurable Connection Caps (`ChatDeliveryProperties`)

| Property | Env Var | Default | Behavior When Limit Reached |
|---|---|---|---|
| `app.chat-delivery.sse-enabled` | `CHAT_DELIVERY_SSE_ENABLED` | `false` | Returns `503 CHAT_STREAM_DISABLED` + `Retry-After: 60`; no `ChatStreamRegistry` bean registered; zero SSE connections or hints emitted. |
| `app.chat-delivery.sse-disabled-retry-after-seconds` | `CHAT_DELIVERY_SSE_DISABLED_RETRY_AFTER_S` | `60` | Value of `Retry-After` header when `sse-enabled=false`. |
| `app.chat-delivery.sse-max-connections-per-user` | `CHAT_DELIVERY_SSE_MAX_CONN_PER_USER` | `5` | **Oldest-connection eviction:** atomically evicts and closes the oldest open stream(s) for that `userId` so a legitimate reconnect after an unclean mobile drop always succeeds without exhausting slots. |
| `app.chat-delivery.sse-max-total-connections` | `CHAT_DELIVERY_SSE_MAX_TOTAL_CONN` | `2000` | **Fail-fast rejection:** if `activeConnections >= maxTotalConnections` (and not replacing an evicted connection of the same user), rejects with `503 SERVICE_BUSY` + `Retry-After: 5`. Keeps SSE headroom well below Tomcat `maxConnections=8192`. |
| `app.chat-delivery.sse-max-frames-per-write-callback` | `CHAT_DELIVERY_SSE_MAX_FRAMES_PER_CALLBACK` | `16` | Maximum SSE frames written per `onWritePossible()` / drain turn before yielding control back to the Servlet container via `asyncContext.start(...)`. |
| `app.chat-delivery.sse-max-pending-matches-per-connection` | `CHAT_DELIVERY_SSE_MAX_PENDING_MATCHES` | `64` | Bounded per-connection coalescing map size (`match_id -> max_message_id`). Exceeding this cap closes the connection with a resynchronization-required outcome; client recovers from PostgreSQL via per-match forward cursor. |
| `app.chat-delivery.sse-send-stall-timeout-ms` | `CHAT_DELIVERY_SSE_SEND_STALL_MS` | `5000` | Watchdog threshold for a backpressured (`isReady() == false`) connection with pending work before eviction and `AsyncContext.complete()`. |
| `app.chat-delivery.sse-heartbeat-interval-ms` | `CHAT_DELIVERY_SSE_HEARTBEAT_MS` | `15000` | Comment heartbeat cadence (`:heartbeat`). |
| `app.chat-delivery.sse-watchdog-interval-ms` | `CHAT_DELIVERY_SSE_WATCHDOG_MS` | `2000` | Sweep cadence checking backpressured stall duration and expired JWTs. |

*(Note on per-user eviction vs global cap: if a Member is already at `maxConnectionsPerUser` and reconnects while the server is at `maxTotalConnections`, evicting their own oldest connection frees 1 slot for their new connection so the total stays `<= maxTotalConnections`.)*

### 5.2 Non-Blocking Slow-Client Isolation (`AsyncContext` + `WriteListener`)

Why Spring `SseEmitter` + a shared blocking executor was rejected (see [ADR 0002](../../adr/0002-servlet-non-blocking-sse-transport.md)):
- In `spring-webmvc-7.0.9`, `ResponseBodyEmitter.send()`, `complete()`, and `completeWithError()` all acquire the same uninterruptible `ReentrantLock writeLock`. Four concurrently stalled sockets block all 4 shared dispatcher threads in blocking Servlet I/O, and a watchdog calling `complete()` blocks itself on `writeLock`.
- Java 21 virtual threads + `SseEmitter` were evaluated and not selected because they scale blocking tasks rather than providing explicit Servlet output-readiness backpressure (`isReady()`).

`ChatStreamRegistry` + `ServletNonBlockingStreamChannel` therefore implement **true Servlet 6 non-blocking delivery**:

1. **Non-blocking `isReady()` gating (zero blocking writes):**
   - `GET /api/v1/chat/stream` starts `AsyncContext`, registers an `AsyncListener` (`onComplete`, `onTimeout`, `onError`), and installs a `WriteListener` on `ServletOutputStream`.
   - Every `write(byte[])` and `flush()` executes **only when `ServletOutputStream.isReady()` returns `true`**. When `isReady()` returns `false`, control returns immediately to the caller / Servlet container without blocking any thread; Tomcat's NIO poller invokes `WriteListener.onWritePossible()` only when the socket becomes writable again.
2. **Per-connection coalescing & bounded pending work (`maxPendingMatchesPerConnection = 64`):**
   - Each connection owns its own `LinkedHashMap<Long, Long>` (`match_id -> max_message_id`) plus coalesced flags for `:connected` and `:heartbeat`.
   - Rapid bursts on the same match coalesce to a single `{match_id, max_message_id}` hint (since the client's `after` cursor fetches every intermediate message in ascending order).
   - If distinct pending matches exceed `maxPendingMatchesPerConnection`, the server closes the connection immediately (resynchronization-required outcome; increments `evictedOverflowCount`). The client reconnects and recovers every committed message from PostgreSQL via per-match **Forward Cursor**.
3. **Bounded write budget per callback (`maxFramesPerWriteCallback = 16`):**
   - `WriteListener.onWritePossible()` and drain turns write at most `maxFramesPerWriteCallback` frames before yielding control back to Tomcat (scheduling a continuation via `asyncContext.start(...)` if additional frames remain and `isReady()` is still `true`).
4. **Stalled-connection detection and cleanup (`sseSendStallTimeoutMs = 5000 ms`):**
   - When `isReady()` transitions to `false` with pending data (or an unflushed write), the connection records `stalledSinceNanos = nanoTimeSource.getAsLong()` (reset on any successful write progress).
   - The periodic watchdog (`sseWatchdogIntervalMs = 2000 ms`) checks all active connections: any connection backpressured longer than `sseSendStallTimeoutMs` (or past JWT `expiresAt`) is marked closed, unlinked from `connections`, and counted in `evictedStalledCount`.
   - Per Servlet 6.0 non-blocking I/O rules, `AsyncContext.complete()` is invoked immediately for writable streams, and deferred to Tomcat's `onWritePossible()` / `onError()` / `onTimeout()` callback when `backpressured == true` (never calling `ServletOutputStream.isReady()` from a non-container thread). Evicted backpressured sockets remain counted against `sseMaxTotalConnections` (`openSocketCount`) until `AsyncListener.onComplete()` confirms Tomcat released the socket.
   - `AsyncListener` guarantees idempotent cleanup on container timeout, client disconnect, or I/O error.

### 5.3 Remaining Operational Boundaries

> [!IMPORTANT]
> **Explicit Boundaries:**
> 1. **Single-instance boundary:** In-memory `ChatStreamRegistry` fans out hints only within one JVM instance (Phase 2 scope; Redis/external brokers out of scope).
> 2. **Provisional performance status:** Non-blocking Servlet writes structurally eliminate thread-pool starvation from slow clients, but end-to-end throughput, latency p95, JVM/PG CPU, and mixed-load impact remain unmeasured until Issue #18 runs on the fixed Kaggle environment.
> 3. **Durability:** Closing a stalled or overflowing stream never drops committed messages; PostgreSQL remains the authoritative **Durable Message History**.

---

## 6. Reconnect Recovery, Client-Visible Deduplication, and Fallback Contract

Because this repository is backend-only, the contract below defines the exact required client behavior (verified against the backend by integration tests and `issue11_chat_driver.py`).

### 6.1 Client State Model

Per authenticated **Member** session, the client maintains:
- `active_matches`: set of `match_id`s from `GET /api/v1/matches`.
- `last_seen_id[match_id]`: highest committed `Message.id` observed for that match (`0` if the match has no observed messages yet).
- `messages_by_id[match_id]`: map/ordered set keyed by `Message.id` (**Client-Visible Deduplication** — inserting an already-known `id` is a no-op; render order is ascending `id`).

### 6.2 Multi-Device Live Delivery and Sender Self-Deduplication

```mermaid
sequenceDiagram
    participant Dev1 as Sender Device 1
    participant Dev2 as Sender Device 2
    participant API as ChatController / ChatService
    participant PG as PostgreSQL 16
    participant SSE as ChatStreamRegistry
    participant Recv as Recipient Device

    Dev1->>API: POST /api/v1/matches/42/messages
    API->>PG: SELECT match FOR UPDATE + INSERT message + COMMIT
    PG-->>API: committed (id = 125)
    API-->>SSE: AFTER_COMMIT ChatMessageCommitted(42, 125, sender, recipient)
    API-->>Dev1: 201 Created {id: 125, ...}
    Note over Dev1: Merges id=125 into messages_by_id[42]<br/>last_seen_id[42] = 125

    par Fanout to both participants
        SSE-->>Dev1: SSE hint {match_id: 42, message_id: 125}
        Note over Dev1: 125 <= last_seen_id[42] → IGNORE (0 HTTP/SQL reads)
    and
        SSE-->>Dev2: SSE hint {match_id: 42, message_id: 125}
        Dev2->>API: GET /api/v1/matches/42/messages?after=124&limit=50
        API->>PG: 3 SQL SELECTs (users, matches, messages id > 124 ASC)
        PG-->>Dev2: {items: [125], next_before: null, next_after: null}
        Note over Dev2: Merges id=125; last_seen_id[42] = 125
    and
        SSE-->>Recv: SSE hint {match_id: 42, message_id: 125}
        Recv->>API: GET /api/v1/matches/42/messages?after=124&limit=50
        API->>PG: 3 SQL SELECTs (users, matches, messages id > 124 ASC)
        PG-->>Recv: {items: [125], next_before: null, next_after: null}
        Note over Recv: Merges id=125; last_seen_id[42] = 125
    end
```

### 6.3 Multi-Match Reconnect Recovery (Never Relying Solely on `Last-Event-ID`)

A single SSE stream multiplexes hints across **all** of a **Member**'s active matches. A single scalar `Last-Event-ID` cannot represent independent per-match cursors or discover messages committed while disconnected when the server holds no replay buffer. On every connect/reconnect:

```mermaid
sequenceDiagram
    participant Client as Member Client
    participant SSE as GET /api/v1/chat/stream
    participant API as GET /api/v1/matches & /messages
    participant PG as PostgreSQL 16

    Note over Client: Network drop / JWT refresh / watchdog eviction
    Client->>SSE: Connect (Authorization: Bearer <valid_jwt>)
    SSE-->>Client: 200 OK (:connected, retry: 3000)

    Note over Client: Reconnect Recovery runs AFTER stream opens<br/>so concurrent live hints are not missed
    Client->>API: GET /api/v1/matches (refresh active match set)
    API->>PG: SELECT active matches
    PG-->>Client: active matches [42, 87]

    loop For each active match M in [42, 87]
        loop While next_after != null (starting at cursor = last_seen_id[M] or 0)
            Client->>API: GET /api/v1/matches/{M}/messages?after={cursor}&limit=50
            API->>PG: SELECT id > cursor ORDER BY id ASC (limit + 1)
            PG-->>Client: {items: [...], next_before: null, next_after: ...}
            Note over Client: Deduplicate into messages_by_id[M] by stable id<br/>Advance last_seen_id[M] = max(last_seen_id[M], item.id)
        end
    end
```

**Why opening the SSE stream *before* running catch-up prevents gaps:** Any message committed *during* the catch-up window either appears in the `after` query results OR produces a live hint on the open stream (which triggers one more `after` fetch if `hint.message_id > last_seen_id[M]`, or is ignored if already fetched). Client-side deduplication by stable `Message.id` makes overlapping reads and duplicate hints completely idempotent.

### 6.4 Degraded / Rolled-Back Fallback and Unmatch Race

```mermaid
sequenceDiagram
    participant Client as Member Client
    participant SSE as GET /api/v1/chat/stream
    participant API as GET /api/v1/matches/{id}/messages

    rect rgb(245, 245, 245)
        Note over Client,API: Rollback / Capacity Degradation Fallback
        Client->>SSE: GET /api/v1/chat/stream
        SSE-->>Client: 503 CHAT_STREAM_DISABLED (Retry-After: 60) or SERVICE_BUSY (Retry-After: 5)
        loop While stream unavailable (until Retry-After + jitter elapses)
            Client->>API: Poll active open chat via ?after={last_seen_id} (or legacy ?limit=20)
            API-->>Client: 200 OK {items, next_before, next_after}
        end
    end

    rect rgb(255, 244, 244)
        Note over Client,API: Hint Racing With Completed Unmatch
        SSE-->>Client: SSE hint {match_id: 42, message_id: 125} (committed pre-unmatch)
        Note over API: Match 42 is cancelled via DELETE /api/v1/matches/42
        Client->>API: GET /api/v1/matches/42/messages?after=124
        API-->>Client: 404 MATCH_NOT_FOUND (no data leaked)
        Note over Client: Remove match 42 from active chat view; stop fetching
    end
```

---

## 7. Authorization, Transaction, Admission, and Unmatch Invariants

Every Phase 1 and Phase 2 invariant remains strictly preserved:

1. **Authentication:** Both `GET /api/v1/matches/{matchId}/messages` and `GET /api/v1/chat/stream` require a valid Bearer JWT verified by `JwtAuthFilter` (`CurrentUser.ID`, `CurrentUser.EXPIRES_AT`) and an existing user (`users.existsById(userId)` → `401 USER_NOT_FOUND` if missing).
2. **Match-scoped authorization:** `GET /api/v1/matches/{matchId}/messages` (for both `before` and `after`) checks `requireParticipant(match, userId)` (`403 MATCH_FORBIDDEN` for non-participants, `404 MATCH_NOT_FOUND` for missing or `CANCELLED` matches). All SQL queries filter `WHERE match_id = :matchId`, preventing cross-match cursor leakage.
3. **No unauthorized data in SSE frames:** `ChatStreamRegistry` keys connections solely by authenticated `userId` and emits only `{match_id, message_id}` for matches where `userId` is `senderUserId` or `recipientUserId` at commit time. No message text is ever sent over SSE; durable retrieval always re-verifies active-match participation in PostgreSQL.
4. **Commit-before-emit & send/unmatch serialization:** `ChatService.send()` retains `MatchRepository.findByIdForMessage(matchId)` (`LockModeType.PESSIMISTIC_WRITE`), which serializes against `MatchRepository.cancelForUser(...)`. `ChatStreamRegistry.onMessageCommitted()` uses `@TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)`, so rolled-back transactions or rejected post-unmatch sends **never** emit hints.
5. **Cancelled match durability:** Unmatching transitions `matches.status` to `CANCELLED` while retaining all committed rows in `messages` and blocking all subsequent reads and sends (`404 MATCH_NOT_FOUND`).
6. **Database admission & rate-limit isolation:**
   - Because `ChatStreamController.subscribe()` uses Servlet `request.startAsync()` directly and returns `void` (rather than Spring `WebAsyncManager`), `DispatcherServlet` invokes `DatabaseAdmissionInterceptor.afterCompletion()` immediately upon controller return — releasing the DB admission lease as soon as `chat.requireActiveUser(userId)` finishes so long-lived SSE streams never hold DB connections or admission slots.
   - `RateLimitInterceptor` continues to guard only `POST /api/v1/matches/{matchId}/messages` (`SEND_MESSAGE`); `GET /messages` catch-up reads and `GET /chat/stream` are not write-rate-limited.

---

## 8. Rollback and Feature-Flag Strategy

### 8.1 Default-Off Rollout Configuration

Production defaults in [application.properties](../../../heartlink/src/main/resources/application.properties):

```properties
# Issue #12 production chat delivery (forward cursor always available; SSE default-off until explicit rollout)
app.chat-delivery.sse-enabled=${CHAT_DELIVERY_SSE_ENABLED:false}
app.chat-delivery.sse-disabled-retry-after-seconds=${CHAT_DELIVERY_SSE_DISABLED_RETRY_AFTER_S:60}
app.chat-delivery.sse-max-connections-per-user=${CHAT_DELIVERY_SSE_MAX_CONN_PER_USER:5}
app.chat-delivery.sse-max-total-connections=${CHAT_DELIVERY_SSE_MAX_TOTAL_CONN:2000}
app.chat-delivery.sse-max-frames-per-write-callback=${CHAT_DELIVERY_SSE_MAX_FRAMES_PER_CALLBACK:16}
app.chat-delivery.sse-max-pending-matches-per-connection=${CHAT_DELIVERY_SSE_MAX_PENDING_MATCHES:64}
app.chat-delivery.sse-send-stall-timeout-ms=${CHAT_DELIVERY_SSE_SEND_STALL_MS:5000}
app.chat-delivery.sse-heartbeat-interval-ms=${CHAT_DELIVERY_SSE_HEARTBEAT_MS:15000}
app.chat-delivery.sse-watchdog-interval-ms=${CHAT_DELIVERY_SSE_WATCHDOG_MS:2000}
```

- **Default state on deploy (`CHAT_DELIVERY_SSE_ENABLED=false`):**
  - `GET /api/v1/matches/{matchId}/messages` supports both `before` (unchanged) and `after` (additive forward cursor).
  - `GET /api/v1/chat/stream` is mapped and returns `503 Service Unavailable` (`CHAT_STREAM_DISABLED`, `Retry-After: 60`) with zero SSE connections and zero hint overhead.
  - Issue #11's `app.chat-experiment.mode` remains `disabled` by default.
- **Explicit activation gate:** Flipping `CHAT_DELIVERY_SSE_ENABLED=true` requires an explicit operator/team rollout decision after passing all automated tests and validating the deployment checklist (and ideally Issue #18 Kaggle evidence).

### 8.2 Viable Rollback Procedure (Zero Code Revert, Zero Data Loss)

To roll back from SSE hints to polling at any time:
1. Set `CHAT_DELIVERY_SSE_ENABLED=false` in the deployment environment and perform a standard rolling/graceful restart of the single instance (`SmartLifecycle.stop()` cleanly closes active SSE streams before Tomcat begins its graceful-shutdown wait).
2. On restart, `GET /api/v1/chat/stream` deterministically returns `503 CHAT_STREAM_DISABLED` with `Retry-After: 60`.
3. Clients immediately degrade to polling `GET /api/v1/matches/{matchId}/messages?after={last_seen_id}` (or legacy `before`-less polling), recovering every committed message from PostgreSQL with zero gaps or duplicates.
4. No database rollback, no schema migration, and no API breaking changes are required.

---

## 9. Testing, Verification, and Rollout Plan

### 9.1 Automated Unit Tests (`ChatStreamRegistryTests` — No DB Required)

Using the internal `NonBlockingStreamChannel` fake adapter and fake monotonic clock (`nanoTimeSource`):
1. **Per-member cap (`5`) & oldest-connection eviction:** Opening a 6th stream for the same `userId` closes connection #1 and keeps #2–#6 active.
2. **Global cap (`2000`):** Opening connection `maxTotalConnections + 1` for a distinct `userId` rejects with `503 SERVICE_BUSY` (`Retry-After: 5`); reconnecting an existing user at their per-user cap still succeeds by evicting their own oldest connection.
3. **Per-connection hint coalescing & overflow resync-close:** Bursting 50 hints for `(user, match 42)` while `isReady() == false` coalesces to the highest `message_id`; exceeding `maxPendingMatchesPerConnection` closes the connection cleanly (`evictedOverflowCount`) without affecting other connections.
4. **Write-budget yielding:** When more than `maxFramesPerWriteCallback` distinct matches are pending while `isReady() == true`, a single callback writes at most `maxFramesPerWriteCallback` frames and schedules continuation cleanly.
5. **Four stalled connections vs fifth healthy connection:** Put 4 connections into backpressured state (`isReady() == false`) with pending hints; verify a 5th healthy connection receives `message.created` immediately with zero blocking or delay, and verify the watchdog evicts the 4 stalled connections once `now - stalledSinceNanos > sseSendStallTimeoutMs` (`evictedStalledCount == 4`).
6. **JWT expiration & graceful shutdown:** Expired connections close on watchdog tick and during drain; `ContextClosedEvent` / `@PreDestroy` completes all active `AsyncContext`s cleanly.
7. **Startup configuration validation & conflict guard:** Reject invalid property bounds and reject `app.chat-delivery.sse-enabled=true` combined with `app.chat-experiment.mode=sse`.

### 9.2 PostgreSQL 16 & Embedded Tomcat Integration Tests (`HEARTLINK_DB_TESTS=true`)

1. **Production forward & backward cursor (`ChatDeliveryCursorApiTests`):**
   - `after=0` on empty match ($H = 0$), ascending order, multi-page `next_after` catch-up with zero gaps/duplicates, `before` pagination unchanged, `before` + `after` rejected `400 VALIDATION_ERROR`, cross-match cursor isolation, `403 MATCH_FORBIDDEN`, `404 MATCH_NOT_FOUND` after unmatch, and consistent nullable `next_after` serialization.
2. **Default-off rollback mode (`ChatDeliveryDisabledTests`):**
   - Default config has `app.chat-delivery.sse-enabled=false`; `GET /api/v1/chat/stream` returns `503 CHAT_STREAM_DISABLED` + `Retry-After: 60`; `GET /api/v1/matches/{matchId}/messages` supports both `before` and `after`; Issue #11 `/api/v1/experimental/...` remains `404`.
   - Update [ChatExperimentDisabledTests.java](../../../heartlink/src/test/java/com/example/heartlink/chat/experimental/ChatExperimentDisabledTests.java#L91) to assert `next_after` is `null` instead of absent.
3. **Embedded Tomcat + PostgreSQL 16 SSE end-to-end (`ChatDeliverySseIntegrationTests`):**
   - `CHAT_DELIVERY_SSE_ENABLED=true` on real embedded Tomcat (`WebEnvironment.RANDOM_PORT`): authentication (`401`), single per-member stream multiplexing multiple active matches, **both** sender's second device and recipient receive `{match_id, message_id}` (no message body in frame), commit-before-emit (rolled-back send emits no hint), send/unmatch race (`PESSIMISTIC_WRITE` + `404` on post-unmatch catch-up), disconnect + multi-match **Reconnect Recovery** from PostgreSQL, duplicate hint **Client-Visible Deduplication**, per-user oldest eviction, global `503 SERVICE_BUSY`, JWT expiry closure, `DatabaseAdmissionInterceptor` lease release (`ChatDeliveryAdmissionWebTests`), and **real 4-stalled-TCP-sockets vs 5th healthy client** isolation proof under embedded Tomcat.
4. **Regression suite:** All existing Phase 1 (`Phase1ApiTests`), Rate Limit (`RateLimitApiTests`), Admission (`DatabaseAdmission*Tests`), Issue #11 (`Chat*Tests`, `ci_smoke_issue11.py`), and Python benchmark unit tests remain green.

### 9.3 Phased Rollout Plan & Dependency on Issue #18

| Phase | Action | Gate / Exit Criteria |
|---|---|---|
| **Phase 1 — Ship code default-off** | Merge Issue #12 with `CHAT_DELIVERY_SSE_ENABLED=false` (additive `after` cursor live; `/api/v1/chat/stream` returns `503 CHAT_STREAM_DISABLED`). | All Maven PG 16 tests, javaagent tests, Python tests, and GitHub Actions CI green. |
| **Phase 2 — Issue #18 Kaggle benchmark audit** | Execute the [Issue #11 Execution Handoff](../benchmark/issue-11-execution-handoff.md) on Kaggle (4-vCPU / 32-GB, Java 21, PG 16): confirm team parameters, run S6 `C = 32` anchor + paired overhead + 3-trial isolated & mixed runs comparing Options A, B, and C (plus hardened `ChatStreamRegistry`). | Raw evidence verifies `p95 ≤ 2 s`, `≤ 100 idle DB reads/s per 1,000 chats`, 0 missing/duplicate messages, `deadlocks_delta == 0`, error/timeout `< 0.1%`, and acceptable JVM/Tomcat headroom. |
| **Phase 3 — Controlled activation** | Explicitly enable `CHAT_DELIVERY_SSE_ENABLED=true` and update ADR 0001 from **Provisional** to **Benchmark-Supported** (or execute the `CHAT_DELIVERY_SSE_ENABLED=false` rollback if Kaggle evidence invalidates Option C). | Team sign-off on Issue #18 published report. |
| **Phase 4 — Experimental cleanup (post-Issue #18)** | Retire `com.example.heartlink.chat.experimental` and `app.chat-experiment.*` once Issue #18 comparative benchmarks are archived. | Issue #18 closed. |
