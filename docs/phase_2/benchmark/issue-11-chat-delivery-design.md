# Issue #11 — Chat Delivery Strategy Experiment Design

Status: **Approved technical design reference; experimental implementation and benchmark execution remain unstarted.**

This design addresses GitHub Issue [#11](https://github.com/cnf166/HEART_LINK_PHASE_2/issues/11). It compares three chat delivery strategies — existing periodic polling, pure PostgreSQL cursor polling, and a new single-instance chat SSE prototype — on identical fixtures, hardware, and workloads. All prototypes remain strictly experimental and disabled by default on `main-phase-2`; production chat delivery is unchanged until Issue [#12](https://github.com/cnf166/HEART_LINK_PHASE_2/issues/12) selects a strategy from benchmark evidence and correctness audits.

Domain terms in this document follow [GLOSSARY.md](../../../GLOSSARY.md).

---

## 1. Problem statement and experiment objectives

### 1.1 Problem context

In Phase 1 and the Phase 2 baseline, chat delivery relies on periodic client polling of `GET /api/v1/matches/{matchId}/messages?limit=20`. At 1,000 open idle chats polling every 2 seconds, the benchmark recorded **498.9 [498.9–499.1] req/s** in Phase 1 and **499.0 [498.8–499.4] req/s** in the Phase 2 baseline ([benchmark-baseline-report.md](benchmark-baseline-report.md)), consuming ~0.78 CPU core (0.55 app + 0.23 PostgreSQL) solely to reload unchanged message history ([requirements.md](../analysis/requirements.md), Problem P4 / NFR-P4).

The existing [NotificationStream.java](../../../heartlink/src/main/java/com/example/heartlink/notification/NotificationStream.java) broadcasts only in-memory `match.created` events (`{notification_id, match_id}`). It is **not** a chat message delivery mechanism and provides no chat message events, match-scoped chat catch-up, or replay cursor.

### 1.2 Issue wording discrepancy and scope confirmation

- **Title vs. body discrepancy (not modified on GitHub):** Issue #11's title reads `[Experiment] Compare chat polling, cursor polling, and existing SSE`, whereas its body specifies a new **chat SSE prototype** that treats events as hints and recovers durable messages from PostgreSQL after reconnect (flagged in collaborator review). Recommended corrected title: `[Experiment] Compare chat polling, cursor polling, and chat SSE prototype`. Issue [#12](https://github.com/cnf166/HEART_LINK_PHASE_2/issues/12)'s Context also refers to `"existing SSE"` and should be aligned at the same time.
- **Single-instance scope:** Consistent with [requirements.md](../analysis/requirements.md) §2 and §7, this experiment evaluates single-instance options only (one Spring Boot application, one PostgreSQL 16 database). Redis Pub/Sub, external message brokers, multi-instance fanout, and new chat product features (read receipts, typing indicators, edits/deletes, media, idempotency keys) are explicitly out of scope.
- **ADR policy:** No delivery-strategy ADR is created by this design. Experimental prototypes are reversible and do not commit Heartlink to a production strategy. The production ADR belongs to Issue #12 once benchmark results and correctness audits are complete.

### 1.3 Objectives and confirmed design baseline

The experiment must quantify trade-offs across three delivery strategies on visibility latency, database read cost, JVM/PostgreSQL resource usage, Hikari connection-acquisition pressure, reconnect correctness, and mixed-load impact on recommendations and swipes.

| Decision area | Confirmed design choice |
|---|---|
| Experimental isolation seam | Default-off feature flag (`app.chat-experiment.mode=disabled`) on `main-phase-2`; dedicated `/api/v1/experimental/...` HTTP adapters keep production `ChatController` and `MessagePageResponse` zero-diff. |
| Forward cursor contract | `after` (`Long >= 0`) with `id > after`, ascending ID order (`ORDER BY id ASC`), and `next_after`; preserve `before` (`>= 1`, `DESC`, `next_before`) unchanged; reject simultaneous `before` and `after` with `400 VALIDATION_ERROR`. |
| Cursor polling scope | Pure PostgreSQL cursor polling only — no in-memory watermark or read-skipping cache. Report logical polls, SQL `SELECT` executions, rows/bytes read, and physical reads separately. |
| Chat SSE topology | One authenticated **Chat Hint Stream** per **Member**, multiplexing hints across that **Member**'s **Active Matches**. |
| Chat SSE payload & recipients | Pure **SSE Hint** `{match_id, message_id}` emitted only after transaction commit to the recipient participant; durable message content is always fetched from PostgreSQL via the **Forward Cursor**. |
| SSE emit isolation | Reuse `NotificationStream`'s lifecycle contract (JWT-expiry timeout, 15 s heartbeat, graceful shutdown) plus per-connection send serialization and bounded non-blocking emit dispatch so slow sockets cannot block `POST /messages`. |
| History-size fixture levels | Inherited historical S7 levels `S7_HIST = [0, 1000, 10000]` with `S7_POLLERS = [200, 1000]` and `S7_POLL_S = 2.0`, explicitly disclosed as provisional pending team confirmation. |
| Benchmark foundation | Extend the active Issue #9 harness ([issue-9-harness-design.md](issue-9-harness-design.md)); do not resurrect the deleted Issue #4 `aiohttp` notebook cell. |
| Workload & reconnect coverage | Isolated-Idle (`0` sends/s), Isolated-Active (fixed spread sends), Chat-Enabled Mixed anchored on S6 `C = 32`, plus PostgreSQL integration tests and an Option C benchmark reconnect-churn pass. |

---

## 2. Current chat architecture and polling cost

### 2.1 Request and persistence path

Every chat HTTP request traverses the following server modules:

1. **[JwtAuthFilter.java](../../../heartlink/src/main/java/com/example/heartlink/common/security/JwtAuthFilter.java):** Validates `Authorization: Bearer <jwt>` on all `/api/v1/**` routes (excluding `/api/v1/auth/**`), populating `CurrentUser.ID` and `CurrentUser.EXPIRES_AT`, or rejecting with `401 UNAUTHENTICATED`.
2. **[DatabaseAdmissionInterceptor.java](../../../heartlink/src/main/java/com/example/heartlink/common/admission/DatabaseAdmissionInterceptor.java):** Active only when `app.db-admission.enabled=true` (disabled by default). Registered at `Ordered.HIGHEST_PRECEDENCE`; classifies `POST /api/v1/swipes` as `SWIPE` and all other `/api/v1/**` endpoints (including chat and SSE) as `OTHER_DATABASE_HTTP`. Releases async/SSE leases in `afterConcurrentHandlingStarted`.
3. **[RateLimitInterceptor.java](../../../heartlink/src/main/java/com/example/heartlink/common/ratelimit/RateLimitInterceptor.java):** Enforces per-account sliding-window limits only on `@RateLimited` handlers (`POST /api/v1/swipes` and `POST /api/v1/matches/{matchId}/messages`). Chat reads (`GET`) and SSE subscriptions are not rate-limited.
4. **[ChatController.java](../../../heartlink/src/main/java/com/example/heartlink/chat/ChatController.java):** Maps `POST /api/v1/matches/{matchId}/messages` (`@RateLimited(RateLimitAction.SEND_MESSAGE)`) and `GET /api/v1/matches/{matchId}/messages` (`limit` default `20`, optional `before`).
5. **[ChatService.java](../../../heartlink/src/main/java/com/example/heartlink/chat/ChatService.java):**
   - `send(userId, matchId, request)` (`@Transactional`): validates content (1–2,000 non-blank Java chars), calls `users.existsById(userId)`, acquires a `PESSIMISTIC_WRITE` row lock via [MatchRepository.java](../../../heartlink/src/main/java/com/example/heartlink/repository/MatchRepository.java) `findByIdForMessage(matchId)` (`SELECT ... FOR UPDATE`), enforces participant membership (`403 MATCH_FORBIDDEN`) and `MatchStatus.ACTIVE` (`404 MATCH_NOT_FOUND`), and inserts a [Message.java](../../../heartlink/src/main/java/com/example/heartlink/entity/Message.java) row via `messages.saveAndFlush(...)`. Holding the `matches` row lock until commit serializes sends with [MatchService.java](../../../heartlink/src/main/java/com/example/heartlink/match/MatchService.java) `cancel(userId, matchId)`.
   - `list(userId, matchId, limit, before)` (`@Transactional(readOnly = true)`): validates `limit ∈ [1, 50]` and `before >= 1`, checks `users.existsById(userId)`, loads the match via `matches.findById(matchId)` (no row lock), checks participant and `ACTIVE` status, and queries [MessageRepository.java](../../../heartlink/src/main/java/com/example/heartlink/repository/MessageRepository.java) with `PageRequest.of(0, limit + 1)` over the composite index `idx_messages_match_id (match_id, id)`. Fetching `limit + 1` rows determines `next_before` without a `COUNT(*)` query.

### 2.2 Per-poll database cost

Because `Match.userA`, `Match.userB`, and `Message.sender` use `FetchType.LAZY` and the DTO calls only `.getId()` on those proxies, Hibernate resolves their foreign-key identifiers without issuing additional `users` fetches. Even so, every single **Idle Poll** executes **three SQL `SELECT` statements** inside a read-only transaction:

| Step | Repository call | SQL work per idle poll |
|---|---|---|
| 1 | `users.existsById(userId)` | Primary-key index lookup on `users` (1 row) |
| 2 | `matches.findById(matchId)` | Primary-key index lookup on `matches` (1 row) |
| 3 | `messages.findByMatchIdOrderByIdDesc(matchId, limit + 1)` | Reverse index scan on `idx_messages_match_id` + heap fetch of up to `21` rows (at `limit = 20`) |

At `1,000` idle chats polling every `2.0 s`, existing polling generates **~500 logical poll requests/s**, **~1,500 SQL `SELECT` executions/s**, and up to **10,000 unchanged message rows/s** serialized into JSON responses (`~1.0–1.5 MB/s` of redundant HTTP response payloads for 50-byte synthetic messages).

### 2.3 Distinction from existing notification SSE

[NotificationController.java](../../../heartlink/src/main/java/com/example/heartlink/notification/NotificationController.java), [NotificationService.java](../../../heartlink/src/main/java/com/example/heartlink/notification/NotificationService.java), [NotificationsCreated.java](../../../heartlink/src/main/java/com/example/heartlink/notification/NotificationsCreated.java), and [NotificationStream.java](../../../heartlink/src/main/java/com/example/heartlink/notification/NotificationStream.java) provide a useful precedent for Spring MVC `SseEmitter` lifecycle management (JWT-expiry timeout, 15 s heartbeat, `ContextClosedEvent` / `@PreDestroy` cleanup, `Cache-Control: no-cache, no-transform`, `X-Accel-Buffering: no`, and `@TransactionalEventListener` after-commit dispatch). However, `NotificationStream`:

- Handles only `match.created` events for `NotificationsCreated`.
- Calls `SseEmitter.send(...)` synchronously on the HTTP writer thread inside `@TransactionalEventListener` and shares `SseEmitter` instances with the 15 s `@Scheduled` heartbeat without per-connection send serialization.
- Has no chat message integration, no match-scoped catch-up contract, and must remain unmodified during Issue #11.

### 2.4 Sequence diagram — Option A (current polling)

```mermaid
sequenceDiagram
    autonumber
    participant Sender as Sender Client
    participant Recipient as Recipient Client (2 s timer)
    participant App as Heartlink App (ChatController / ChatService)
    participant DB as PostgreSQL (users, matches, messages)

    Note over Recipient,DB: Idle cycle (repeats every 2.0 s even with 0 new messages)
    Recipient->>App: GET /api/v1/matches/{matchId}/messages?limit=20
    App->>DB: SELECT users (existsById)
    App->>DB: SELECT matches (findById)
    App->>DB: SELECT messages WHERE match_id=? ORDER BY id DESC LIMIT 21
    DB-->>App: up to 21 unchanged rows
    App-->>Recipient: 200 {items: [20 unchanged messages], next_before}
    Recipient->>Recipient: Merge & deduplicate by message.id (no UI change)

    Note over Sender,Recipient: Active send
    Sender->>App: POST /api/v1/matches/{matchId}/messages {content}
    App->>DB: BEGIN; SELECT matches FOR UPDATE; INSERT messages (id=124); COMMIT
    DB-->>App: committed row id=124
    App-->>Sender: 201 {id:124, sender_id, content, created_at}

    Note over Recipient: Waits up to 2.0 s until next scheduled poll
    Recipient->>App: GET /api/v1/matches/{matchId}/messages?limit=20
    App->>DB: 3 SELECTs (users, matches, top 21 messages)
    App-->>Recipient: 200 {items: [id=124, 19 older messages], next_before}
    Recipient->>Recipient: Deduplicate by id -> message 124 becomes visible
```

---

## 3. Three delivery strategies and module design

Following the codebase design principles (deep modules with small interfaces placed at clean seams), all experimental behavior sits behind a single configuration seam without altering production interfaces.

### 3.1 Experimental isolation seam and module shape

| Module | Role & seam placement | Interface | Adapters / variance |
|---|---|---|---|
| `ChatService` (existing) | Core chat persistence & authorization module (external seam for controllers and integration tests). | `send`, `list` (unchanged); adds internal `listForward` / `listExperimental` and publishes `MessageCreated` inside `send`. | Production `ChatController` calls `send` and `list` only. Experimental `ChatExperimentController` calls `listExperimental`. |
| `ChatExperimentController` (new, conditional) | HTTP adapter registered **only** when `app.chat-experiment.mode` is `cursor` or `sse`. | `GET /api/v1/experimental/matches/{matchId}/messages` (`cursor`, `sse`); `GET /api/v1/experimental/chat/stream` (`sse` only). | Absent (`404`) when `mode=disabled`; keeps production `ChatController` and `MessagePageResponse` zero-diff. |
| `ChatHintStream` (new, conditional) | Deep single-instance SSE registry module registered **only** when `app.chat-experiment.mode=sse`. | `subscribe(userId, expiresAt) -> SseEmitter`, `onMessageCreated(MessageCreated)` (`AFTER_COMMIT`), `heartbeat()`, `shutdown()`. | Hides per-connection send locks, bounded non-blocking emit queue, JWT-expiry checks, heartbeat ticks, and cleanup behind 4 small methods. |
| `ChatExperimentProperties` (new) | Configuration module bound to `app.chat-experiment.*`. | `mode` (`DISABLED` default, `CURSOR`, `SSE`), bounded SSE emit queue/worker defaults. | Startup validation rejects unknown modes or non-positive queue bounds when enabled. |

No hypothetical ports are introduced for `MessageRepository` or `SseEmitter` because PostgreSQL is local-substitutable via `docker-compose.test.yml` and `ChatHintStream`'s in-process dispatch can be tested directly through its interface.

### 3.2 Option A — Existing polling (control)

- **Configuration:** `app.chat-experiment.mode=disabled` (default).
- **Behavior:** Production `GET /api/v1/matches/{matchId}/messages?limit=20` and `POST /api/v1/matches/{matchId}/messages` execute with zero experimental beans registered.
- **Role in experiment:** Establishes the unchanged control baseline on the exact same commit SHA, fixtures, and harness.

### 3.3 Option B — Pure PostgreSQL cursor polling (experimental)

- **Configuration:** `app.chat-experiment.mode=cursor`.
- **Behavior:** Clients initialize `lastSeenId` on chat open via production `GET /api/v1/matches/{matchId}/messages?limit=20` (`lastSeenId = items[0].id` if non-empty, else `0`). Every `2.0 s`, clients call `GET /api/v1/experimental/matches/{matchId}/messages?after=<lastSeenId>&limit=50`, drain any continuation pages while `next_after != null`, and advance `lastSeenId` to the highest received `id`.
- **Database access:** Pure PostgreSQL — **no in-memory watermark or read-skipping cache**. Each poll still executes `users.existsById`, `matches.findById`, and `findByMatchIdAndIdGreaterThanOrderByIdAsc(matchId, after, PageRequest.of(0, limit + 1))` using the existing `idx_messages_match_id (match_id, id)` index in forward scan order.
- **Expected trade-off (stated upfront):** When a chat is idle, the third query hits the right edge of `(match_id, id)` and returns **0 message rows**, drastically reducing rows fetched, heap tuple visits, and HTTP payload bytes compared with Option A. However, at `1,000` idle chats polling every `2.0 s`, Option B still generates **~500 logical poll requests/s** and **~1,500 SQL `SELECT` executions/s**. It will **not** be credited with passing `≤ 100 idle DB reads/s per 1,000 chats` merely because zero message rows are returned.

#### Sequence diagram — Option B (pure PostgreSQL cursor polling)

```mermaid
sequenceDiagram
    autonumber
    participant Sender as Sender Client
    participant Recipient as Recipient Client (2 s timer)
    participant App as Heartlink App (ChatExperimentController / ChatService)
    participant DB as PostgreSQL (users, matches, messages)

    Note over Recipient,DB: Initial open (latest history via existing endpoint)
    Recipient->>App: GET /api/v1/matches/{matchId}/messages?limit=20
    App->>DB: 3 SELECTs (latest <=20 rows)
    App-->>Recipient: 200 {items: [id=123, ...], next_before}
    Recipient->>Recipient: lastSeenId = 123 (or 0 if items is empty)

    Note over Recipient,DB: Idle cursor poll (repeats every 2.0 s)
    Recipient->>App: GET /api/v1/experimental/matches/{matchId}/messages?after=123&limit=50
    App->>DB: SELECT users (existsById)
    App->>DB: SELECT matches (findById)
    App->>DB: SELECT messages WHERE match_id=? AND id > 123 ORDER BY id ASC LIMIT 51
    DB-->>App: 0 rows
    App-->>Recipient: 200 {items: [], next_before: null, next_after: null}

    Note over Sender,Recipient: Active send
    Sender->>App: POST /api/v1/matches/{matchId}/messages {content}
    App->>DB: BEGIN; SELECT matches FOR UPDATE; INSERT messages (id=124); COMMIT
    App-->>Sender: 201 {id:124, sender_id, content, created_at}

    Note over Recipient: Next 2.0 s cursor poll retrieves only unseen delta
    Recipient->>App: GET /api/v1/experimental/matches/{matchId}/messages?after=123&limit=50
    App->>DB: 3 SELECTs (id > 123 ORDER BY id ASC LIMIT 51)
    DB-->>App: 1 row [id=124]
    App-->>Recipient: 200 {items: [id=124], next_before: null, next_after: null}
    Recipient->>Recipient: Deduplicate by id, set lastSeenId=124 -> visible
```

### 3.4 Option C — Chat SSE prototype (experimental)

- **Configuration:** `app.chat-experiment.mode=sse` (activates both the experimental forward-cursor read route and the experimental **Chat Hint Stream** route).
- **Behavior:** Each active **Member** opens one authenticated `GET /api/v1/experimental/chat/stream` connection and tracks `lastSeenId` per open match. While idle, no periodic `GET .../messages` polls occur (**0 logical idle DB reads/s**, **0 idle SQL `SELECT`s/s**); only in-memory 15 s `: heartbeat` comments keep sockets liveness-checked.
- **Write & emit path:** `ChatService.send` persists and commits the **Message** row inside `@Transactional` while holding the `matches` row lock, publishing an immutable `MessageCreated(matchId, messageId, recipientUserId)` event. Only after PostgreSQL commits (`@TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)`), `ChatHintStream` dispatches a pure **SSE Hint** (`{match_id, message_id}`) to the recipient's active SSE connection(s).
- **Client catch-up path:** Upon receiving a hint for an open match (when `message_id > lastSeenId`), or unconditionally after any disconnect/reconnect, the client calls `GET /api/v1/experimental/matches/{matchId}/messages?after=<lastSeenId>&limit=50` until `next_after == null`, deduplicating by `message.id` before displaying.

---

## 4. API and cursor semantics

### 4.1 Production endpoints (unchanged in all modes)

| Method & path | Request / query | Response | Notes |
|---|---|---|---|
| `POST /api/v1/matches/{matchId}/messages` | JSON `{ "content": "1..2000 non-blank chars" }` | `201 Created`: `{ id, sender_id, content, created_at }` | `@RateLimited(SEND_MESSAGE)`. Publishes internal `MessageCreated` after commit (no-op when SSE disabled). |
| `GET /api/v1/matches/{matchId}/messages` | `limit` (default `20`, `1..50`), `before` (optional `Long >= 1`) | `200 OK`: `{ items: MessageResponse[], next_before: Long \| null }` | Unchanged Phase 1 contract: `ORDER BY id DESC`, `id < before`. |

### 4.2 Experimental forward-cursor endpoint (`mode ∈ {cursor, sse}`)

```http
GET /api/v1/experimental/matches/{matchId}/messages?after=123&limit=50
Authorization: Bearer <access_token>
```

Response (`200 OK`):

```json
{
  "items": [
    { "id": 124, "sender_id": 2, "content": "hello", "created_at": "2026-12-20T15:00:00Z" }
  ],
  "next_before": null,
  "next_after": null
}
```

#### Parameter and validation rules

| Parameter / combination | Allowed domain | SQL semantics | Continuation cursor | Error on violation |
|---|---|---|---|---|
| Neither `before` nor `after` | `limit ∈ [1, 50]` (default `20`) | `WHERE match_id = :matchId ORDER BY id DESC LIMIT limit + 1` | `next_before = items.getLast().id()` if `rows.size() > limit`, else `null`; `next_after = null` | `400 VALIDATION_ERROR` |
| `before` only | `before >= 1`, `limit ∈ [1, 50]` | `WHERE match_id = :matchId AND id < :before ORDER BY id DESC LIMIT limit + 1` | `next_before = items.getLast().id()` if `rows.size() > limit`, else `null`; `next_after = null` | `400 VALIDATION_ERROR` |
| `after` only | `after >= 0`, `limit ∈ [1, 50]` | `WHERE match_id = :matchId AND id > :after ORDER BY id ASC LIMIT limit + 1` | `next_after = items.getLast().id()` if `rows.size() > limit`, else `null`; `next_before = null` | `400 VALIDATION_ERROR` |
| Both `before` and `after` | Forbidden | Rejected before database access | — | `400 VALIDATION_ERROR` |

#### Key cursor invariants

1. **`before` preservation:** Existing backward history pagination (`before >= 1`, `ORDER BY id DESC`, `next_before`) is never overloaded or altered.
2. **Empty-match uniformity (`after = 0`):** Accepting `after = 0` (`id > 0`) allows a client opening an empty match (`H = 0`) to use the exact same forward-catch-up loop as matches with existing history (`H > 0`). Negative values (`after < 0`) return `400 VALIDATION_ERROR`.
3. **Complete gap-free pagination:** Because `after` orders results ascending (`ORDER BY id ASC`), when `k > limit` messages commit between polls or during a disconnect, page 1 returns the oldest `limit` unseen messages and sets `next_after = items.getLast().id()`. Looping `after = next_after` while `next_after != null` drains all `k` messages chronologically without creating middle gaps.
4. **Client cursor advancement:** Whenever `items` is non-empty on a forward read, the client updates `lastSeenId = max(lastSeenId, items.getLast().id())`. When `items` is empty (`next_after == null`), `lastSeenId` stays unchanged.
5. **Cross-match isolation:** Every repository query predicates on `match_id = :matchId` after verifying caller participation in that **Active Match**. Supplying a message ID belonging to another match can never expose rows from that other match.
6. **No commit-order ID gaps within a match:** PostgreSQL `BIGINT` `IDENTITY` sequences allocate IDs before commit, which can cause out-of-order visibility across concurrent inserts on unlocked tables. In Heartlink, however, `ChatService.send` acquires `SELECT ... FOR UPDATE` on the parent `matches` row **before** `messages.saveAndFlush(...)` allocates the sequence ID, and holds that lock until commit. Consequently, all committed `messages.id` values within a single `match_id` become visible in strictly increasing order under `READ COMMITTED`, eliminating skipped-ID anomalies on `id > :after`.

### 4.3 Experimental Chat Hint Stream endpoint (`mode = sse` only)

```http
GET /api/v1/experimental/chat/stream
Authorization: Bearer <access_token>
Accept: text/event-stream
```

- **Success (`200 OK`):** `Content-Type: text/event-stream`, `Cache-Control: no-cache, no-transform`, `X-Accel-Buffering: no`.
- **Errors:** `401 UNAUTHENTICATED` (missing, invalid, or expired JWT), `401 USER_NOT_FOUND` (user deleted), `404` (endpoint absent when `mode != sse`).

---

## 5. SSE topology, event format, lifecycle, and reconnect flow

### 5.1 Topology and wire format

- **One stream per Member:** `ChatHintStream` indexes active connections in `ConcurrentHashMap<Long, Set<Connection>>` keyed by authenticated `userId`, multiplexing hints across all **Active Matches** of that **Member**. Multiple devices for the same `userId` are supported by the per-user `Set<Connection>`, while each 1,000-chatter benchmark run holds exactly 1,000 open SSE connections (one per active chatter).
- **Wire frames:**
  - Initial handshake:
    ```text
    : connected
    retry: 3000

    ```
  - **SSE Hint** frame (strictly `{match_id, message_id}` — no `content`, no `sender_id`, no `created_at`):
    ```text
    id: 124
    event: message.created
    data: {"match_id":42,"message_id":124}

    ```
  - Heartbeat every `15 s`:
    ```text
    : heartbeat

    ```

### 5.2 Lifecycle, concurrency, and backpressure invariants

1. **JWT-bounded timeout:** Mirroring [NotificationStream.java](../../../heartlink/src/main/java/com/example/heartlink/notification/NotificationStream.java#L34-L39), `timeout = Duration.between(clock.instant(), expiresAt).toMillis()`; non-positive timeouts fail immediately with `401 UNAUTHENTICATED`. Every send also re-checks `clock.instant().isBefore(connection.expiresAt())` and closes expired streams.
2. **Non-blocking `POST` isolation:** Unlike `NotificationStream` (which invokes `SseEmitter.send` synchronously on the HTTP writer thread inside `@TransactionalEventListener`), `ChatHintStream` enqueues post-commit hint tasks onto a dedicated bounded single/small-pool emit executor (`chat-sse-dispatch`, e.g., bounded queue capacity `4,096`, `DiscardPolicy` or explicit drop-and-close on slow connection). A slow or half-open SSE client cannot stall `POST /messages` `201 Created` responses or exhaust Tomcat request threads.
3. **Per-connection send serialization:** Each `Connection` guards `SseEmitter.send(...)` and `complete()` with its own lightweight lock so concurrent hint emissions and the 15 s `@Scheduled` heartbeat never write concurrently to the same `SseEmitter`.
4. **Cleanup and graceful shutdown:** `onCompletion`, `onTimeout`, and `onError` idempotently remove the `Connection` from the per-user set (evicting empty sets from the map so memory stays bounded). `@EventListener(ContextClosedEvent.class)` and `@PreDestroy` close all emitters before Tomcat begins graceful shutdown wait.
5. **Admission-control compatibility:** If `app.db-admission.enabled=true` is ever combined with SSE, `ChatExperimentController.stream` completes `requireUser(userId)` synchronously and returns `SseEmitter`, so `DatabaseAdmissionInterceptor.afterConcurrentHandlingStarted` immediately releases the database admission lease rather than holding it for the stream's lifetime.
6. **Recipient-only emission:** `ChatHintStream` emits `message.created` only to `recipientUserId` (the other participant of the match). The sender already receives the committed `MessageResponse` in `POST 201`, avoiding a race where a `{match_id, message_id}` hint arrives on the sender's SSE socket before HTTP `201` completes and triggers a redundant `after` query. *(Multi-device sender sync is noted as an Issue #12 follow-up trade-off.)*

### 5.3 Four-stage observability model and client catch-up contract

The prototype and benchmark keep four lifecycle stages strictly separate:

1. **Durable database commit:** `messages` row committed in PostgreSQL with stable `id` (sole source of truth).
2. **Server event emission:** `ChatHintStream` writes `event: message.created` after commit (best-effort; dropped/failed emits are recorded separately and never invalidate the committed message).
3. **Client event receipt:** SSE consumer parses `id` and `data.{match_id, message_id}` (ephemeral trigger only).
4. **Client cursor catch-up:** Client executes `GET /api/v1/experimental/matches/{matchId}/messages?after=<lastSeenId>&limit=50`, loops while `next_after != null`, deduplicates by `message.id` against its local `visibleById` map, and renders newly seen messages.

**Client coalescing rule:** Per match, the client tracks `lastSeenId`, `fetchInFlight`, and `fetchAgain`. When a hint arrives with `message_id <= lastSeenId`, the client ignores it (0 HTTP/DB calls). When `message_id > lastSeenId` and a catch-up request is already in flight, the client sets `fetchAgain = true` instead of issuing overlapping parallel fetches; once the in-flight request completes, if `fetchAgain` is true (or `lastSeenId < maxHintId`), it runs one follow-up `after` read.

**Reconnect rule:** The server never buffers or replays missed hints from memory (even if a client sends `Last-Event-ID`). Immediately after a reconnected stream receives `: connected`, the client runs the `after=<lastSeenId>` catch-up loop for every open match.

### 5.4 Sequence diagram — Option C live delivery (four distinct stages)

```mermaid
sequenceDiagram
    autonumber
    participant Sender as Sender Client
    participant App as Heartlink App (ChatService / ChatHintStream)
    participant DB as PostgreSQL (Durable Truth)
    participant Recv as Recipient Client (SSE + HTTP)

    Note over Recv,App: Stream established once per Member (0 idle DB reads)
    Recv->>App: GET /api/v1/experimental/chat/stream (Bearer JWT)
    App->>DB: SELECT users (existsById)
    App-->>Recv: 200 text/event-stream (: connected, retry: 3000)

    Note over Sender,DB: Stage 1 — Durable database commit
    Sender->>App: POST /api/v1/matches/42/messages {content}
    App->>DB: BEGIN; SELECT matches FOR UPDATE; INSERT messages (id=124); COMMIT
    DB-->>App: Committed (id=124)
    App-->>Sender: 201 {id:124, sender_id, content, created_at}

    Note over App,Recv: Stage 2 — Server event emission (AFTER_COMMIT, bounded async dispatch)
    App--)Recv: SSE id:124 / event:message.created / data:{"match_id":42,"message_id":124}

    Note over Recv: Stage 3 — Client event receipt (hint only, no content)
    Recv->>Recv: message_id (124) > lastSeenId (123) -> schedule catch-up

    Note over Recv,DB: Stage 4 — Client cursor catch-up from PostgreSQL
    Recv->>App: GET /api/v1/experimental/matches/42/messages?after=123&limit=50
    App->>DB: SELECT users; SELECT matches (ACTIVE); SELECT messages id > 123 ORDER BY id ASC LIMIT 51
    DB-->>App: [id=124]
    App-->>Recv: 200 {items:[{id:124, sender_id, content, created_at}], next_before:null, next_after:null}
    Recv->>Recv: Deduplicate by id, lastSeenId=124 -> message 124 visible
```

### 5.5 Sequence diagram — SSE disconnect, reconnect recovery, and duplicate hint handling

```mermaid
sequenceDiagram
    autonumber
    participant Sender as Sender Client
    participant App as Heartlink App
    participant DB as PostgreSQL (Durable Truth)
    participant Recv as Recipient Client (lastSeenId=124)

    Note over Recv,App: Network drop closes SSE socket (server removes Connection on IOException/onError)
    Recv--xApp: TCP disconnect

    Note over Sender,DB: Messages 125..180 commit while recipient is offline (> limit=50)
    Sender->>App: POST messages (56 sends -> ids 125..180)
    App->>DB: Commit ids 125..180
    App->>App: AFTER_COMMIT: no active connection for recipient -> 0 hints delivered (durable rows safe)

    Note over Recv,App: Client reconnects after backoff
    Recv->>App: GET /api/v1/experimental/chat/stream (Bearer JWT)
    App->>DB: SELECT users (existsById)
    App-->>Recv: 200 text/event-stream (: connected)

    Note over Recv,DB: Unconditional post-reconnect Forward Cursor catch-up (multi-page)
    Recv->>App: GET /api/v1/experimental/matches/42/messages?after=124&limit=50
    App->>DB: SELECT messages WHERE match_id=42 AND id > 124 ORDER BY id ASC LIMIT 51
    App-->>Recv: 200 {items:[125..174], next_after:174}
    Recv->>Recv: Deduplicate & render 125..174; lastSeenId=174

    Note over App,Recv: Live hint for id=181 (or duplicate hint for id=174) arrives mid-catch-up
    App--)Recv: SSE event:message.created {"match_id":42,"message_id":174}
    Recv->>Recv: 174 <= lastSeenId (174) -> ignored (0 duplicate renders, 0 extra requests)

    Recv->>App: GET /api/v1/experimental/matches/42/messages?after=174&limit=50
    App->>DB: SELECT messages WHERE match_id=42 AND id > 174 ORDER BY id ASC LIMIT 51
    App-->>Recv: 200 {items:[175..180], next_after:null}
    Recv->>Recv: Deduplicate & render 175..180; lastSeenId=180 (0 missing, 0 duplicates)
```

---

## 6. Authorization, transaction, and unmatch invariants

All three strategies preserve every Phase 1 correctness rule ([requirements.md](../analysis/requirements.md) BR-6, BR-7, NFR-C4; [chat.md](../../../heartlink/docs/chat.md)):

| Invariant | Enforcement mechanism across Options A, B, and C |
|---|---|
| Valid authenticated **Member** | `JwtAuthFilter` verifies signature and expiry (`401 UNAUTHENTICATED`). Every read, write, and SSE subscribe checks `users.existsById(userId)` (`401 USER_NOT_FOUND`). |
| Match-participant isolation | Every `POST` and `GET` (`before` and `after`) checks `match.userA.id == userId \|\| match.userB.id == userId` (`403 MATCH_FORBIDDEN`). SSE hints are routed solely by `recipientUserId` derived from the committed `Match` row — never from client-supplied target IDs. |
| **Active Match** gate | Non-existent or `CANCELLED` matches return `404 MATCH_NOT_FOUND` on every `POST` and `GET` (`before` and `after`). Historical message rows remain preserved in `messages`. |
| Send-vs-unmatch serialization | `ChatService.send` locks the `matches` row (`PESSIMISTIC_WRITE`) before checking status and inserting the message; `MatchService.cancel` updates the same `matches` row (`WHERE id = :matchId AND status = 'ACTIVE'`). Once `DELETE /api/v1/matches/{matchId}` commits (`204`), no subsequent `POST` can commit. |
| Commit-before-emit | `ChatHintStream.onMessageCreated` is annotated `@TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)`. Rolled-back sends (validation error, DB constraint failure, unmatch `404`) emit **zero** SSE hints. |
| No content exposure after unmatch | Because SSE frames carry `{match_id, message_id}` only (no message text), a hint emitted just before an unmatch commits still forces the recipient to call `GET /api/v1/experimental/matches/{matchId}/messages?after=...`, which checks `MatchStatus.ACTIVE` in PostgreSQL and returns `404 MATCH_NOT_FOUND`. |
| Emit failure isolation | Any `IOException`, `IllegalStateException`, or queue saturation in `ChatHintStream` closes or drops only the affected SSE connection and never rolls back or fails the sender's committed `201 Created` response. |

### Sequence diagram — Message send racing with unmatch

```mermaid
sequenceDiagram
    autonumber
    participant Sender as Participant A (Send)
    participant Canceller as Participant B (Unmatch)
    participant App as Heartlink App (ChatService / MatchService / ChatHintStream)
    participant DB as PostgreSQL (matches row lock)
    participant Recv as Participant B (SSE + Catch-Up)

    rect rgb(235, 245, 255)
        Note over Sender,Recv: Ordering 1 — Unmatch commits first
        Canceller->>App: DELETE /api/v1/matches/42
        Sender->>App: POST /api/v1/matches/42/messages {content}
        App->>DB: UPDATE matches SET status='CANCELLED' WHERE id=42 AND status='ACTIVE' (acquires row lock)
        App->>DB: SELECT matches WHERE id=42 FOR UPDATE (blocks on row lock)
        DB-->>App: 1 row updated; COMMIT
        App-->>Canceller: 204 No Content
        DB-->>App: Lock released; returns match with status='CANCELLED'
        App->>App: requireParticipant sees CANCELLED -> throws 404 MATCH_NOT_FOUND (rollback)
        App-->>Sender: 404 MATCH_NOT_FOUND (0 rows inserted, 0 SSE hints emitted)
    end

    rect rgb(245, 250, 235)
        Note over Sender,Recv: Ordering 2 — Send commits first, unmatch commits immediately after
        Sender->>App: POST /api/v1/matches/42/messages {content}
        App->>DB: SELECT matches WHERE id=42 FOR UPDATE (acquires row lock)
        Canceller->>App: DELETE /api/v1/matches/42
        App->>DB: UPDATE matches SET status='CANCELLED' ... (waits for send lock)
        App->>DB: INSERT messages (id=125); COMMIT (releases row lock)
        App-->>Sender: 201 {id:125, ...}
        App--)Recv: AFTER_COMMIT SSE hint {"match_id":42,"message_id":125} (no content)
        DB-->>App: Unmatch acquires lock, updates status='CANCELLED', COMMIT
        App-->>Canceller: 204 No Content
        Recv->>App: GET /api/v1/experimental/matches/42/messages?after=124
        App->>DB: SELECT matches -> status='CANCELLED'
        App-->>Recv: 404 MATCH_NOT_FOUND (no content exposed; row 125 retained durably in DB)
    end
```

---

## 7. Benchmark workload and experimental matrix

### 7.1 Inherited S7 parameters and missing standalone specification disclosure

Inspection of the repository confirmed that **no standalone "approved spec" document defining Issue #11's message-history sizes exists in this checkout** (consistent with [requirements.md](../analysis/requirements.md) §6.2 / §8 A1 and Issue #18). The only tracked message-history levels in git history come from the pinned historical S1–S7 notebook at commit `1080aea8722c4a0d8efeedb9fc90ac4e31c73f6d` (`heartlink_kaggle_bench.ipynb`, Cell 1 and Cell 23):

| Parameter | Inherited S7 value | Exact historical meaning in `1080aea8` | Status for Issue #11 |
|---|---|---|---|
| `S7_HIST` | `[0, 1000, 10000]` | Pre-seeded message count per match across 8 matches per level in `S7c_list_history` (not used by `S7e_polling`, which polled `SPREAD` matches populated by `S7a_send_spread`). | **Provisional inherited benchmark values — requires team confirmation before final experiment execution.** |
| `S7_POLLERS` | `[200, 1000]` | Concurrent polling clients in `S7e_polling`. | Fixed by Issue #11 scope (`200` and `1,000` pollers / open chats). |
| `S7_POLL_S` | `2.0` s | Per-poller interval in `S7e_polling` (staggered random start in `[0, 2.0)` s). | Fixed by Issue #11 scope (`2`-second interval). |

*(The active [bench.ipynb](../../../heartlink/benchmark/bench.ipynb) seeds `SEED_MESSAGES = 20` for its simulated-session workload; Issue #11 overrides chat-match seeding explicitly to `H ∈ {0, 1000, 10000}` per matrix cell so history size is a controlled independent variable across Options A, B, and C.)*

### 7.2 Extending the active Issue #9 harness

Issue #4's earlier `S6_with_chat` cell (commit `6bf53e3`) was deleted when [bench.ipynb](../../../heartlink/benchmark/bench.ipynb) replaced `heartlink_kaggle_bench.ipynb`. Issue #11 therefore **extends the active Issue #9 harness** ([issue-9-harness-design.md](issue-9-harness-design.md)) rather than resurrecting the deleted Issue #4 driver:

```mermaid
flowchart LR
  P["issue11_workload.py planner"] --> J["plan.json + S6 C=32 anchor"]
  J --> C["issue11_chat_driver.py (Options A/B/C + sender + reconnect churn)"]
  J --> K["measure_issue9_fairness.js (S6 recs/swipes/matches in mixed runs)"]
  C -->|Chat HTTP + SSE| App["Heartlink App (CHAT_EXPERIMENT_MODE=disabled|cursor|sse)"]
  K -->|S6 HTTP| App
  App --> DB[("PostgreSQL 16")]
  App -->|Hikari + SSE emit probes| I["Issue9Agent javaagent"]
  DB --> M["issue9_monitor.py + PG stat deltas"]
  App --> M
  C --> R["Immutable per-run bundle"]
  K --> R
  I --> R
  M --> R
  R --> E["issue11_metrics.py + acceptance report"]
```

- **Reused unchanged:** `measure_simulated_traffic.js`, historical S1–S7 commit `1080aea8`, Issue #9 S6 anchor validation (`issue9_workload.py`), `measure_issue9_fairness.js` (for mixed-load S6 recommendations/swipes/matches), and `SseFrameParser` (`issue9_sse.py`).
- **Targeted benchmark-only extensions:**
  - `Issue9Agent.java` / `Issue9AgentSink.java`: observe `event:message.created` frames in `SseSendAdvice` alongside `event:match.created` so chat server-emission counts and timestamps are captured without touching production code.
  - `issue9_monitor.py`: capture `pg_stat_database` (`xact_commit`, `blks_read`, `blks_hit`, `tup_returned`, `tup_fetched`), `pg_stat_user_tables` (`seq_scan`, `seq_tup_read`, `idx_scan`, `idx_tup_fetch` for `users`, `matches`, `messages`), `pg_statio_user_tables`, and `pg_stat_statements` (if enabled in benchmark PostgreSQL options) snapshots at exact measurement-window start and end.
  - `issue11_chat_driver.py`: deterministic `aiohttp` driver implementing identical Option A polling, Option B cursor polling, and Option C SSE + `after` catch-up clients, plus deterministic spread message sender and Option C reconnect-churn injector.

### 7.3 Fixed controls for fair comparison

Every comparison cell across Options A, B, and C must hold the following invariant:

- **Hardware & OS:** Fixed Kaggle 4 vCPUs / 32 GB RAM (app, PostgreSQL 16, and load generators colocated); record CPU/RAM/cgroup telemetry separately for app, PostgreSQL, and host.
- **Software & pinned SHAs:** One immutable application SHA (toggled solely by `CHAT_EXPERIMENT_MODE=disabled|cursor|sse`) and one immutable benchmark-driver SHA recorded in `metadata.json`.
- **Runtime settings:** `JVM_OPTS="-Xms1g -Xmx2g"`, `PG_OPTS="-c shared_buffers=512MB -c max_connections=200"`, unchanged Hikari and Tomcat effective defaults (captured at startup by `Issue9Agent`), `DB_ADMISSION_ENABLED=false`.
- **Rate-limit control:** Keep `RATE_LIMIT_ENABLED` explicitly fixed and recorded across all three options (recommended: keep `RATE_LIMIT_ENABLED=true` at default quotas and verify `0` HTTP `429` responses during spread active sends, because `20` sends/s spread across `200`–`1,000` matches is `0.02`–`0.10` sends/s/member — well below the `12 / 60 s` sustained limit; if a higher send rate is ever tested, record the setting change as a separate experiment).
- **Fixtures & seed:** `50,000` users, `SEED = 42`, `P ∈ {200, 1000}` dedicated active matches (distinct user pairs so `P` chatters hold `P` open chats), each match pre-seeded with `H ∈ {0, 1000, 10000}` deterministic messages (fixed payload length matching S7, e.g., ~50 bytes), `ANALYZE` before warmup. Re-seed clean state before every trial.
- **Window duration:** Lock one warmup + measurement window identically across A, B, and C (recommended: `WARMUP = 10 s`, `DURATION = 60 s`, `DRAIN = 10 s` so 1,000 pollers complete 30 full 2 s poll cycles per trial while staying tractable on Kaggle; confirm before execution — see §11).

### 7.4 Experimental matrix

Each cell executes **3 independent trials** (median and `[min–max]` range), applying the 5% / range-crossing borderline rerun rule ([requirements.md](../analysis/requirements.md) §6.4).

| Run family | Options | Open chats (`P`) | History (`H`) | Chat send rate | S6 mixed traffic | Trials | Primary questions answered |
|---|---|---:|---:|---|---|---:|---|
| **1. Isolated-Idle** | A, B, C | `200`, `1000` | `0`, `1000`, `10000` | `0` sends/s | None | `54` | Idle HTTP req/s, 4-tier DB read cost (`≤ 100 idle DB reads/s per 1,000 chats`), rows/bytes, open connections, JVM/PG CPU & RSS. |
| **2. Isolated-Active** | A, B, C | `200`, `1000` | `0`, `1000`, `10000` | Fixed spread `20` sends/s | None | `54` | **Message Visibility Latency** p95 (`≤ 2 s`), active DB/HTTP overhead, Hikari wait, 0 missing / 0 duplicate messages. |
| **3. Chat-Enabled Mixed** | A, B, C | `200`, `1000` | `0`, `1000`, `10000` | Fixed spread `20` sends/s | Issue #9 S6 `C = 32` anchor (recs + swipes + matches) | `54` (+ `3` no-chat S6 controls) | Recommendation & swipe p95 degradation, Hikari acquisition wait under mixed load, chat visibility p95 under contention. |
| **4. Reconnect-Churn** | C | `200`, `1000` | `1000`, `10000` | Fixed spread `20` sends/s | None (optional mixed follow-up) | `12` | Forced disconnect (10% of SSE clients every 10 s): reconnect recovery latency, DB read spike, Hikari wait, 0 missing / 0 duplicate audit. |

- **S6 anchor scope:** Anchoring mixed runs on `C = 32` matches the primary Phase 1/2 mixed-session concurrency ([benchmark-baseline-report.md](benchmark-baseline-report.md)). `C = 8` and `C = 64` are reserved as conditional follow-ups only if `C = 32` results are borderline or inconclusive.
- **Instrumentation sanity check:** Reuse the Issue #9 paired instrumented-vs-uninstrumented short run covering the full monitoring stack (`Issue9Agent`, `issue9_monitor.py`, SSE client receiver) and report measured perturbation before interpreting full matrix results.

---

## 8. Metrics, correctness audits, and acceptance criteria

### 8.1 Metric definitions

| Metric | Definition & measurement source |
|---|---|
| **HTTP requests/s** | Completed and offered requests/s per endpoint class (`chat_poll` / `chat_catchup`, `chat_send`, `chat_sse_connect`, `recommendations`, `swipes`, `matches`), with Issue #9 conservation accounting (`scheduled = started + dropped`; `started = completed + timed_out + failed + in_flight`). |
| **DB reads — Tier 1: Logical poll/catch-up reads/s** | Completed `GET .../messages` requests/s hitting `ChatService` during the measurement window. |
| **DB reads — Tier 2: SQL `SELECT` executions/s** | Per-statement SQL read executions/s from PostgreSQL `pg_stat_statements` deltas (when enabled) cross-checked against `pg_stat_user_tables` (`idx_scan + seq_scan`) deltas on `users`, `matches`, and `messages`. Explicitly exposes the 3-`SELECT`s-per-poll cost. |
| **DB reads — Tier 3: Rows & bytes read** | PostgreSQL `idx_tup_fetch + seq_tup_read` deltas on `messages`, HTTP response body bytes received by chat clients, and `EXPLAIN (ANALYZE, BUFFERS)` shared hit/read blocks per `H ∈ {0, 1000, 10000}`. |
| **DB reads — Tier 4: Physical database reads** | `pg_stat_database.blks_read` and `pg_statio_user_tables` (`heap_blks_read + idx_blks_read`) deltas, reported separately from cache hits (`blks_hit`). |
| **PostgreSQL & JVM CPU / memory** | 1-second `issue9_monitor.py` process-tree CPU cores and RSS bytes for PostgreSQL and JVM, kept separate from host and cgroup metrics. |
| **Hikari connection acquisition wait** | Real nanosecond acquisition p50/p95/p99 and timeout count from `Issue9Agent` (`MetricsTrackerFactory`), plus active/idle/total/pending gauges. Never inferred from HTTP latency. |
| **Open connections & resource usage** | Concurrent established SSE connections (Option C), client HTTP keep-alive sockets, JVM thread count, JVM RSS, and Tomcat active async requests/max settings captured at startup. |
| **Message Visibility Latency** | `t_client_visible_monotonic - t_send_201_monotonic` (colocated single-host monotonic clock) for each message sent during the measurement window, reported as p50/p95/p99/max. `t_client_visible_monotonic` is recorded only when the recipient client adds `message_id` (with durable `content` retrieved from PostgreSQL) to its deduplicated visible set. Also report 4-stage breakdowns (`commit -> emit`, `emit -> receipt`, `receipt -> catchup_visible`) for Option C. |
| **Reconnect recovery** | Per forced-disconnect event: elapsed monotonic time from reconnected `: connected` frame to the last missed committed `message_id` becoming visible, plus per-second catch-up RPS and Hikari wait during reconnect churn. |
| **Missing & duplicate client-visible messages** | Audited post-run against PostgreSQL `SELECT id, match_id, sender_id FROM messages WHERE id > :seed_max_id`: `missing = \|expected_ids - visible_unique_ids\|`, `duplicate_visible = total_visible_renders - \|visible_unique_ids\|`. Duplicate raw SSE hints and duplicate raw HTTP rows (e.g., Option A repeated history) are counted separately so internal dedup activity stays visible. |
| **Mixed-load impact on recs & swipes** | `cross_workload_increase_pct = ((mixed_p95 - control_p95) / control_p95) * 100` for `GET /recommendations` and `POST /swipes` at matched `C = 32` offered rates, reported alongside absolute p50/p95/p99 and error rates. |

### 8.2 Explicit evaluation rule for `≤ 100 idle DB reads/s per 1,000 chats`

Issue #11 specifies `≤ 100 idle DB reads/s per 1,000 chats` without stating whether `"DB reads/s"` counts logical poll requests/s (Tier 1), SQL `SELECT` executions/s (Tier 2), or physical block reads/s (Tier 4). **This design flags that ambiguity explicitly and prohibits selecting a favorable denominator:**

- Report all four tiers side-by-side for every option.
- Evaluate the `≤ 100 reads/s per 1,000 chats` target against **both** Tier 1 (logical poll reads/s) and Tier 2 (SQL `SELECT` executions/s).
- A strategy returning 0 message rows or 0 physical disk blocks while still issuing ~500 logical poll queries/s (~1,500 SQL `SELECT`s/s) — such as pure PostgreSQL Option B at a 2 s interval — **must be reported as failing the idle DB read target**, while still crediting its measured reduction in rows/bytes read and CPU.

### 8.3 Acceptance criteria and recommendation gate

| Criterion | Target | Invalidation / decision rule |
|---|---|---|
| **Message Visibility Latency** p95 | `≤ 2,000 ms` | Measured in Isolated-Active and Chat-Enabled Mixed across all `P` and `H`. |
| Idle DB reads per 1,000 chats | `≤ 100 reads/s` | Evaluated on Tier 1 and Tier 2 in Isolated-Idle at `P = 1,000`. |
| Missing client-visible messages | `0` | Any non-zero value invalidates the strategy's correctness pass. |
| Duplicate client-visible messages | `0` | Any non-zero value invalidates the strategy's correctness pass. |
| Reconnect recovery completeness | `100%` committed messages recovered, `0` duplicates | Required in both PostgreSQL integration tests and Option C reconnect-churn trials. |
| Authorization, unmatch & deadlock audits | `0` violations, `0` deadlocks | Checked after every trial. |
| Application error / timeout rate | `< 0.1%` | Over offered requests; generator-dropped iterations reported separately and never hidden. |
| Statistical rigor | Median & `[min–max]` of 3 independent trials | Rerun if median is within 5% of any threshold or range crosses a threshold. |

**Recommendation rule:** Issue #11 recommends a strategy for Issue #12 **only** if it meets every target and preserves reconnect and authorization correctness. If no single option passes every requirement, the report records each unmet requirement honestly without redefining denominators or relaxing correctness checks.

---

## 9. File-level implementation plan

No application or benchmark files in this table are created or modified by this design task.

### 9.1 Experimental Spring Boot modules (strictly default-off)

| Path | Planned responsibility | Production impact when `mode=disabled` |
|---|---|---|
| `heartlink/src/main/resources/application.properties` | Add `app.chat-experiment.mode=${CHAT_EXPERIMENT_MODE:disabled}` (and bounded SSE dispatch queue defaults). | None (`disabled` default). |
| `heartlink/src/main/java/com/example/heartlink/chat/experimental/ChatExperimentProperties.java` | Typed `@ConfigurationProperties("app.chat-experiment")` with startup validation. | Inactive when `disabled`. |
| `heartlink/src/main/java/com/example/heartlink/chat/experimental/ExperimentalMessagePageResponse.java` | Record `{ items, next_before, next_after }` for the experimental read route only. | Unused; production `MessagePageResponse` stays zero-diff. |
| `heartlink/src/main/java/com/example/heartlink/chat/experimental/MessageCreated.java` | Immutable internal post-commit event record `(matchId, messageId, recipientUserId)`. | Zero listeners registered when `mode != sse`. |
| `heartlink/src/main/java/com/example/heartlink/chat/experimental/ChatHintStream.java` | Deep single-instance per-user SSE hint registry (`@ConditionalOnProperty(...havingValue="sse")`): JWT-expiry timeout, 15 s heartbeat, per-connection send lock, bounded async emit executor, `AFTER_COMMIT` listener, graceful shutdown. | Bean not created. |
| `heartlink/src/main/java/com/example/heartlink/chat/experimental/ChatExperimentController.java` | Conditional HTTP adapter exposing `GET /api/v1/experimental/matches/{matchId}/messages` (`cursor`/`sse`) and `GET /api/v1/experimental/chat/stream` (`sse` only). | Bean not created (`404`). |
| `heartlink/src/main/java/com/example/heartlink/repository/MessageRepository.java` | Add `findByMatchIdAndIdGreaterThanOrderByIdAsc(Long matchId, Long after, Pageable pageable)`. | Unused method; existing queries untouched. |
| `heartlink/src/main/java/com/example/heartlink/chat/ChatService.java` | Add `listExperimental(userId, matchId, limit, before, after)` and publish `MessageCreated` inside `send(...)` via `ApplicationEventPublisher`; keep `list(...)` and `send(...)` signatures/behavior identical. | Production `list(...)` unchanged; `send(...)` publishes event with zero listeners. |

**Explicitly untouched production files:** [ChatController.java](../../../heartlink/src/main/java/com/example/heartlink/chat/ChatController.java), [MessagePageResponse.java](../../../heartlink/src/main/java/com/example/heartlink/chat/dto/MessagePageResponse.java), [NotificationStream.java](../../../heartlink/src/main/java/com/example/heartlink/notification/NotificationStream.java), [NotificationController.java](../../../heartlink/src/main/java/com/example/heartlink/notification/NotificationController.java), [MatchService.java](../../../heartlink/src/main/java/com/example/heartlink/match/MatchService.java), [DatabaseAdmissionInterceptor.java](../../../heartlink/src/main/java/com/example/heartlink/common/admission/DatabaseAdmissionInterceptor.java), and [openapi.yaml](../../../heartlink/openapi.yaml).

### 9.2 Automated tests

| Path | Planned responsibility |
|---|---|
| `heartlink/src/test/java/com/example/heartlink/chat/experimental/ChatExperimentDisabledTests.java` | Verifies default `mode=disabled` leaves `/api/v1/matches/{matchId}/messages` unchanged, returns `404` on experimental routes, and does not instantiate `ChatHintStream`. |
| `heartlink/src/test/java/com/example/heartlink/chat/experimental/ChatCursorApiTests.java` | PostgreSQL-backed (`HEARTLINK_DB_TESTS=true`) integration tests for `after=0`, `after > 0`, ascending order, multi-page `next_after`, unchanged `before`, `before+after` rejection, auth, cross-match cursor safety, and unmatch rejection. |
| `heartlink/src/test/java/com/example/heartlink/chat/experimental/ChatSsePrototypeTests.java` | PostgreSQL-backed (`HEARTLINK_DB_TESTS=true`) tests for SSE subscribe, JWT expiry, pure `{match_id, message_id}` hint payload, recipient-only emit, rollback non-emit, disconnect/reconnect multi-page recovery, duplicate-hint dedup, send-vs-unmatch concurrency race, and `DatabaseAdmission` async lease release. |
| `heartlink/src/test/java/com/example/heartlink/chat/experimental/ChatHintStreamTests.java` | Fast in-process unit tests for `ChatHintStream` per-connection send serialization, slow-client backpressure/drop isolation, heartbeat/expiry closure, and graceful shutdown. |

### 9.3 Benchmark harness extensions (extending Issue #9)

| Path | Planned responsibility |
|---|---|
| `heartlink/benchmark/instrumentation/src/main/java/com/cnf166/heartlink/benchagent/Issue9Agent.java` & `Issue9AgentSink.java` | Extend `SseSendAdvice` to record `event:message.created` emissions alongside `event:match.created`. |
| `heartlink/benchmark/issue9_monitor.py` | Add optional start/end window PostgreSQL stat snapshots (`pg_stat_database`, `pg_stat_user_tables`, `pg_statio_user_tables`, `pg_stat_statements`) on the existing read-only monitoring connection. |
| `heartlink/benchmark/issue11_workload.py` | Pure matrix planner: validates `S7_HIST`, `S7_POLLERS`, `S7_POLL_S`, S6 `C = 32` anchor provenance, and generates deterministic trial plans. |
| `heartlink/benchmark/issue11_chat_driver.py` | Async `aiohttp` driver for Options A, B, and C, spread sender, reconnect-churn injector, per-message visibility timing, and client-visible deduplication ledger. |
| `heartlink/benchmark/issue11_metrics.py` | Computes 4-tier DB read metrics, visibility percentiles, 4-stage SSE reconciliation, missing/duplicate audits, and median/range/borderline checks. |
| `heartlink/benchmark/issue11_run.py` | Single-trial orchestrator composing `Issue9Monitor`, `Issue9Agent`, `measure_issue9_fairness.js` (for mixed runs), and `issue11_chat_driver.py`. |
| `heartlink/benchmark/test_issue11_workload.py`, `test_issue11_metrics.py` | Unit tests for matrix planning, 4-tier DB read accounting, visibility/dedup/missing-ID reconciliation, and non-regression of Issue #9 controls. |

---

## 10. Testing strategy

All automated verification follows the codebase-design rule that **the module's interface is the test surface**: assert observable HTTP/SSE outcomes and durable PostgreSQL state rather than private internals, reusing the disposable PostgreSQL 16 test instance (`heartlink/docker-compose.test.yml`, port `55432`, `HEARTLINK_DB_TESTS=true`, matching [Phase1ApiTests.java](../../../heartlink/src/test/java/com/example/heartlink/Phase1ApiTests.java)).

### 10.1 Required test categories

1. **Disabled-mode isolation (`ChatExperimentDisabledTests`):**
   - Default configuration starts with `ChatHintStream` and `ChatExperimentController` absent from the Spring context.
   - `GET /api/v1/experimental/matches/{id}/messages` and `GET /api/v1/experimental/chat/stream` return `404`.
   - Production `POST`/`GET /api/v1/matches/{id}/messages` and existing `Phase1ApiTests` pass identically with zero schema drift (`next_after` absent from production JSON).
2. **Forward & backward cursor contract (`ChatCursorApiTests`, PostgreSQL):**
   - `after=0` retrieves messages on a previously empty match (`H = 0`) in ascending ID order.
   - `after > 0` drains `> limit` unseen messages across multiple pages via `next_after` until `next_after == null` with 0 skipped or duplicated rows.
   - `before` preserves reverse chronological order and `next_before` semantics unchanged.
   - Simultaneous `before` and `after`, `after < 0`, `before < 1`, `limit < 1`, and `limit > 50` all return `400 VALIDATION_ERROR`.
   - Cross-match cursor IDs never leak messages; non-participants receive `403 MATCH_FORBIDDEN`; cancelled or missing matches receive `404 MATCH_NOT_FOUND`; missing users receive `401 USER_NOT_FOUND`.
3. **SSE hint, lifecycle, and transaction invariants (`ChatSsePrototypeTests`, PostgreSQL):**
   - Missing, invalid, or expired JWT returns `401 UNAUTHENTICATED`; unknown user returns `401 USER_NOT_FOUND`.
   - Emitted frame contains `id: <messageId>`, `event: message.created`, and JSON containing strictly `match_id` and `message_id` (no `content`, `sender_id`, or `created_at`).
   - Only the recipient receives the hint; a third user in another match never receives it.
   - Forced transaction rollback after `ChatService.send` persists `0` rows and emits `0` SSE hints.
   - A broken/closed recipient SSE socket never causes `POST /messages` to fail or roll back.
   - With `app.db-admission.enabled=true`, holding open SSE streams does not exhaust database admission permits for subsequent HTTP requests.
4. **Reconnect recovery and deduplication (`ChatSsePrototypeTests`, PostgreSQL):**
   - Disconnect recipient, commit `1` message and `> 50` (multi-page) messages while offline, reconnect, run `after` catch-up → every committed `message_id` appears once in client-visible state (`0` missing, `0` duplicates).
   - Replay duplicate hints and out-of-order hints while catching up → `0` duplicate client-visible messages.
   - Unmatch while recipient is disconnected → catch-up returns `404 MATCH_NOT_FOUND`, no new content is exposed, and historical rows remain in PostgreSQL.
5. **Send-vs-unmatch and monotonic-ID concurrency (`ChatSsePrototypeTests`, PostgreSQL):**
   - `CyclicBarrier` concurrent `POST /messages` vs `DELETE /matches/{id}`: zero sends starting after completed unmatch return `201`, zero `5xx`, zero hints emitted for `404`-rejected sends.
   - Concurrent sends to the same match interleaved with `after` reads: every committed ID is observed in strict ascending order with zero skipped IDs.
6. **In-process backpressure and benchmark harness unit tests (`ChatHintStreamTests`, `test_issue11_*.py`):**
   - Verify per-connection send serialization under concurrent emit + heartbeat, slow-socket drop/close isolation, and `ContextClosedEvent` cleanup.
   - Verify benchmark planner arithmetic, 4-tier DB metric calculation, visibility/dedup/missing-ID reconciliation, and unchanged Issue #9 test suite (`test_issue9_*.py`).

---

## 11. Risks, trade-offs, and unresolved assumptions

| Risk / assumption | Impact if unaddressed | Mitigation / required resolution |
|---|---|---|
| **Missing standalone spec for `S7_HIST = [0, 1000, 10000]`** | Experiment might test different history depths than external evaluators expect. | Explicitly disclosed as inherited from pinned historical notebook `1080aea8`. **Obtain team confirmation before executing the full matrix.** |
| **Measurement duration alignment** | Historical S7 used `5 s` warmup / `30 s` measurement; active `bench.ipynb` uses `60 s` / `300 s`. | Confirm and lock one fixed warmup/measurement duration (recommended `10 s` / `60 s`) across all three options before execution. |
| **Ambiguity of `"idle DB reads/s"` unit** | Reporting only 0 returned rows or 0 physical reads could falsely pass Option B. | Report all 4 tiers (logical polls/s, SQL `SELECT`s/s, rows/bytes, physical reads) and evaluate the `≤ 100/s` target against both Tier 1 and Tier 2. |
| **Option B cannot hit `≤ 100 idle DB reads/s` at 2 s polling** | Pure DB cursor polling still issues ~500 poll reads/s (~1,500 SQL `SELECT`s/s) at 1,000 idle chats. | Treat this as an expected, honest experimental outcome; do not add an unapproved cache or lengthen poll interval past the 2 s visibility target. |
| **Colocated Kaggle 4 vCPU saturation** | `1,000` concurrent SSE/polling clients + k6 S6 mixed load + JVM + PostgreSQL share 4 vCPUs; generator saturation could distort latency. | Track generator scheduling lag and dropped iterations separately; monitor process vs. host/cgroup CPU; run short preflight calibration before the full matrix. |
| **Tomcat connection/async limits at 1,000 SSE streams** | Default Tomcat settings plus mixed HTTP requests may contend on connection limits or async dispatch. | Capture effective Tomcat `maxThreads`, `maxConnections`, and `acceptCount` at startup via `Issue9Agent`; do not tune Tomcat during Issue #11. |
| **SSE reconnect storm DB burst** | Mass disconnect/reconnect triggers simultaneous `after` catch-up queries across all open matches, potentially spiking Hikari acquisition wait. | Measured explicitly in Run Family 4 (Reconnect-Churn) with Hikari acquisition percentiles and per-second DB read series. |
| **Single-host clock correlation** | Cross-process latency between sender, server, and receiver can drift if wall clocks jump. | Measure end-to-end **Message Visibility Latency** within `issue11_chat_driver.py` using one monotonic clock (`time.monotonic_ns()`); use UTC timestamps only for secondary cross-process stage correlation. |
| **Multi-device sender sync deferred** | Recipient-only `{match_id, message_id}` hints do not push a sender's own messages to a second device owned by that same sender. | Documented as an intentional Issue #11 prototype trade-off; revisit in Issue #12 if Option C is selected. |
| **Rate-limit interaction during active sends** | If per-member send rate exceeds `12 / 60 s` or `6 / 10 s`, `429` responses would pollute error rates. | Spread `20` sends/s uniformly across `200`–`1,000` distinct matches (`0.02`–`0.10` sends/s/member), record `RATE_LIMIT_ENABLED` in metadata, and assert `0` unintended `429`s. |
| **Issue #11 / #12 GitHub wording** | Title/Context still say `"existing SSE"` instead of `"chat SSE prototype"`. | Maintainer should update Issue #11 title and Issue #12 Context manually; no automated GitHub mutation is performed here. |

---

## 12. Execution gate

Do not begin full benchmark execution until:
1. The team confirms the provisional history sizes `S7_HIST = [0, 1000, 10000]` and fixed trial duration (`warmup` / `duration`).
2. Experimental modules are implemented behind `app.chat-experiment.mode=disabled` and all automated disabled-mode, cursor, SSE, reconnect, and send-vs-unmatch PostgreSQL tests pass.
3. The Issue #9 S6 `C = 32` anchor has verified provenance and the full-stack instrumentation perturbation check is reported.
4. Production chat delivery remains unchanged (`mode=disabled`) until Issue #12 selects a strategy based on completed Issue #11 evidence and correctness audits.
