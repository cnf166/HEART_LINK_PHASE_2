# Heartlink Phase 2 — Technical Design: In-Memory Rate Limiter (Issue #17)

**Status:** Phase 2 Technical Design — ready for review before implementation.  
**Issue:** [#17 — `[Performance] Implement an evidence-based rate limiter`](https://github.com/cnf166/HEART_LINK_PHASE_2/issues/17)  
**Upstream contract:** [#16](https://github.com/cnf166/HEART_LINK_PHASE_2/issues/16) and [`docs/phase_2/analysis/rate-limit-evidence-and-model.md`](../analysis/rate-limit-evidence-and-model.md)  
**Requirements:** [`docs/phase_2/analysis/requirements.md`](../analysis/requirements.md) (`BR-9`, `FR-14`, `NFR-R1`–`NFR-R4`, `NFR-P3`, §6.4, §7)

> [!IMPORTANT]
> The default limits (`36 / 60s` and `12 / 10s` for swipe; `12 / 60s` and `6 / 10s` for message send) are **synthetic Phase 2 demo assumptions** established in Issue #16, **not** production-approved quotas. Production rollout remains gated on privacy-safe usage evidence and explicit product-owner review.

---

## 1. Goals and Non-Goals

### Goals
- Enforce per-member, per-action dual-window rate limits for the single-instance Spring Boot application:
  - `POST /api/v1/swipes` → key `(userId, SWIPE)`: **36 req / 60 s** (sustained) and **12 req / 10 s** (burst).
  - `POST /api/v1/matches/{matchId}/messages` → key `(userId, SEND_MESSAGE)` globally across all matches: **12 req / 60 s** (sustained) and **6 req / 10 s** (burst).
- Reject over-limit requests **after JWT authentication** (`CurrentUser.ID`) and **before** controller deserialization/validation, service execution, or PostgreSQL access (`NFR-R3`).
- Return HTTP `429 Too Many Requests`, RFC 9110 §10.2.3 integer `Retry-After` header (`>= 1` s), and the existing `ApiError` JSON envelope (`FR-14`).
- Guarantee atomic concurrency correctness under parallel requests without a global lock.
- Bound JVM heap usage cleanly without silently evicting active entries to bypass rate limits.
- Keep the design small, testable through a narrow deep-module interface, dependency-free (Java 21 + existing Spring Boot 4.1.1 starters), and fully configurable/disableable.

### Non-Goals
- Rate limiting `GET /api/v1/matches/{matchId}/messages`, `/api/v1/auth/**`, `/api/v1/recommendations`, `/api/v1/matches`, or `/api/v1/notifications`.
- IP-wide quotas, bot-detection heuristics, or moderation policy.
- Redis, Kafka, API Gateway, multi-instance coordination, or PostgreSQL-backed rate-limit tables (`NFR-R3`, `requirements.md` §2 & §7).
- Persisting rate-limit counters across application restarts.
- Modifying business logic, authentication behavior, or Phase 1 invariants.

---

## 2. Algorithm Evaluation and Decision

Both actions enforce **two simultaneous rolling time windows**: a **60-second sustained window** and a **10-second burst window**. The test contract in [`rate-limit-evidence-and-model.md`](../analysis/rate-limit-evidence-and-model.md) requires strict window ceilings (`RL-2a`–`RL-3b`: at most `N` requests accepted in any 60 s / 10 s window) and exact recovery after waiting `Retry-After` (`RL-5`).

### Comparison Matrix

| Criterion | Fixed-Window Counter | Sliding-Window Counter (Weighted) | Dual Token Bucket (60 s + 10 s) | **Sliding-Window Log (`long[]` Ring Buffer) — SELECTED** |
|---|---|---|---|---|
| **Correctness** | Enforces count per static wall-aligned bucket only; does **not** enforce rolling windows. | Approximates a rolling window using linear overlap weighting of the previous bucket. | Controls average refill rate + burst capacity, not strict rolling-window counts. | **Exact** enforcement of both strict rolling 60 s and 10 s windows from a single monotonic timestamp ring buffer. |
| **Boundary behavior** | **Unacceptable:** allows up to **2× the limit** across a bucket boundary (e.g., 12 swipes at `t=9.9s` + 12 at `t=10.1s` = 24 in 0.2 s), bypassing `RL-2`/`RL-3`. | Smooths edge spikes, but linear weighting assumes uniform prior-window spacing; can over-reject legitimate bursts or under-reject clustered bursts. | Continuous refill allows `12` at `t=0` + `11` refilled tokens across `0..10s` = up to **23 req in 10 s**, violating `RL-3a`'s strict `12 / 10 s` ceiling. | **Zero boundary bypass.** At any instant `now`, rolling counts over `(now - W, now]` are mathematically exact. |
| **Memory per active key** | `O(1)` (~48 B/key) | `O(1)` (~64–80 B/key for dual windows) | `O(1)` (~80–96 B/key for two buckets) | `O(sustainedLimit)` (~392 B/key for `SWIPE` `[36]`, ~200 B/key for `SEND_MESSAGE` `[12]`; 50,000 active keys ≤ **20 MB**, <1% of 2 GB heap). |
| **CPU per request** | `O(1)` | `O(1)` | `O(1)` | **`O(1)` amortized** (each timestamp inserted once and evicted once from head; burst check is an **`O(1)` direct index lookup**, zero loop, zero per-request allocation). |
| **Concurrency** | Atomic per-key update; still structurally broken at boundaries. | Atomic per-key update; dual-window approximation adds subtle race/rounding edge cases. | Must check both buckets atomically before deducting from either to avoid half-deducted tokens. | Single per-key `ConcurrentHashMap.compute` critical section checks both windows and appends atomically; rejected requests never mutate the ring buffer. |
| **`Retry-After` accuracy** | Exact to bucket end, but arbitrary/unfair depending on arrival offset. | Approximate; waiting the computed `Retry-After` can still fail `RL-5` immediately on retry. | Exact (`max(sustainedWait, burstWait)`). | **Exact:** computes exact nanoseconds until the oldest blocking timestamp in each exceeded window ages out; guarantees `RL-5` recovery succeeds. |
| **Maintainability** | Trivial, but fails correctness requirements. | Medium; approximation drift makes boundary tests brittle. | Medium; fractional refill math and dual-bucket rollback logic are trickier to audit. | High; ~100 lines of self-contained Java 21 with zero external dependencies and deterministic unit tests. |

### Decision & Trade-off
Select **Exact Sliding-Window Log backed by a fixed-capacity primitive `long[]` ring buffer** per `(userId, action)` key.

- **Key trade-off:** Memory per active key scales linearly with `sustainedLimit` (`O(sustainedLimit)`) rather than `O(1)`. At Phase 2's small limits (`36` and `12`), the footprint is tiny (~200–400 B/key; ≤ 20 MB at 50,000 active keys). Startup configuration validation caps `sustainedLimit` (e.g., `<= 10_000`) so misconfiguration cannot cause runaway heap allocation.
- **No conflict with Phase 1:** Aligns with the Phase 1 recommendation (exact rolling 60 s & 10 s windows, pre-validation enforcement, accepted-only quota recording, exact `Retry-After`). *(Note: GitHub Issue #17 has not yet been edited to replace the stale Issue #15 text; that synchronization remains part of the review gate before coding.)*

---

## 3. Architecture & Module Responsibilities

Following the repository's deep-module design principles (`/codebase-design`), all rate-limiting behavior sits behind a **small, high-leverage interface** in a single cohesive package `com.example.heartlink.common.ratelimit` (matching existing `common.security` and `common.error` packages). No speculative SPIs, factories, or third-party dependencies are introduced.

```
com.example.heartlink.common.ratelimit
├── RateLimitAction.java          (enum: SWIPE, SEND_MESSAGE)
├── RateLimited.java              (method annotation marking protected controller handlers)
├── RateLimitDecision.java        (record: allowed, retryAfterSeconds)
├── RateLimitProperties.java      (@ConfigurationProperties("app.rate-limit") record + validation)
├── SlidingWindowRateLimiter.java (DEEP MODULE: dual-window ring buffer, concurrency, TTL, maxKeys)
├── RateLimitInterceptor.java     (HTTP ADAPTER: Spring MVC HandlerInterceptor + ApiError 429 writer)
└── RateLimitConfig.java          (@Configuration + @ConditionalOnProperty WebMvcConfigurer wiring)
```

### Module Inventory

| Module | Role (`/codebase-design`) | Interface & Responsibilities |
|---|---|---|
| `SlidingWindowRateLimiter` | **Deep Module** | **Interface:** `RateLimitDecision tryConsume(long userId, RateLimitAction action)` (plus package-private `evictExpired()` and `trackedKeyCount()` for tests). **Hidden implementation:** monotonic timestamp ring buffer (`WindowState`), dual-window `O(1)` check, atomic per-key `ConcurrentHashMap.compute`, exact `Retry-After`, idle TTL expiration, bounded `maxKeys` capacity guard. |
| `LongSupplier` (`nanoTimeSource`) | **Seam** | Monotonic nanosecond time source injected into `SlidingWindowRateLimiter`. Two real adapters: `System::nanoTime` in production and a controllable fake clock in unit/integration tests. |
| `RateLimitInterceptor` | **Adapter** (HTTP Seam) | Implements Spring MVC `HandlerInterceptor#preHandle`. Resolves `RateLimitAction` from the resolved `HandlerMethod`, reads `CurrentUser.ID`, invokes `tryConsume`, and on rejection writes `429` + `Retry-After` + `ApiError` JSON body and returns `false`. |
| `RateLimitProperties` | **Configuration Module** | Immutable Java `record` bound to `app.rate-limit.*` (matching `JwtProperties`). Validates all limits, windows, and capacity bounds eagerly at startup. |
| `RateLimitDecision` | **Value Type** | Immutable `record RateLimitDecision(boolean allowed, long retryAfterSeconds)` with `allow()` and `reject(long retryAfterSeconds)` factories. Pure return value—no HTTP coupling inside the core module. |
| `RateLimitConfig` | **Wiring Module** | `@Configuration` + `WebMvcConfigurer` enabling `RateLimitProperties`, providing the `SlidingWindowRateLimiter` bean, and registering `RateLimitInterceptor` **only when `app.rate-limit.enabled=true`**. |

**Deletion test:** Deleting `SlidingWindowRateLimiter` would force dual-window math, concurrency synchronization, `Retry-After`, and memory bounding into controllers or filters. Every other class is a thin, necessary adapter or value type—zero pass-through layers.

---

## 4. Enforcement Seam & Request Lifecycle

### Actual Request Lifecycle (Verified Against Codebase)

```
HTTP Request
  → Tomcat Servlet Container
  → JwtAuthFilter (OncePerRequestFilter; verifies Bearer JWT, sets CurrentUser.ID, returns 401 if invalid)
  → DispatcherServlet
      → RequestMappingHandlerMapping (resolves exact HandlerMethod)
      → RateLimitInterceptor.preHandle()  ◀── ENFORCEMENT SEAM
            ├── REJECTED → HTTP 429 + Retry-After + ApiError JSON → return false
            │              (NO JSON deserialization, NO @Valid, NO controller, NO service, NO PostgreSQL)
            └── ALLOWED  → return true
      → RequestMappingHandlerAdapter (deserializes JSON body, binds @PathVariable, runs @Valid)
      → SwipeController#swipe / ChatController#send
      → SwipeService / ChatService (@Transactional)
      → PostgreSQL 16 (HikariCP)
```

### Comparison: Servlet Filter vs. `HandlerInterceptor`

Verified repository facts ([`JwtAuthFilter.java`](../../../heartlink/src/main/java/com/example/heartlink/common/security/JwtAuthFilter.java), [`SecurityConfig.java`](../../../heartlink/src/main/java/com/example/heartlink/common/security/SecurityConfig.java), [`Phase1ApiTests.java`](../../../heartlink/src/test/java/com/example/heartlink/Phase1ApiTests.java#L52)):
- Heartlink does **not** use Spring Security's filter chain (`pom.xml` includes only `spring-security-crypto`).
- `JwtAuthFilter` is a plain `@Component` extending `OncePerRequestFilter` with **no `@Order`** and **no `FilterRegistrationBean`**.
- `Phase1ApiTests.java:52` initializes `MockMvc` with `MockMvcBuilders.webAppContextSetup(context).addFilters(filter).build()`, wiring only `JwtAuthFilter`.

| Dimension | Option A: Servlet Filter (`OncePerRequestFilter`) | **Option B: Spring MVC `HandlerInterceptor` — SELECTED** |
|---|---|---|
| **Ordering after `JwtAuthFilter`** | Requires modifying `JwtAuthFilter` (adding `@Order` or `FilterRegistrationBean`s for both filters) to guarantee execution order. | **Guaranteed by Servlet/Spring MVC lifecycle:** all servlet filters finish before `DispatcherServlet` invokes interceptors, so `CurrentUser.ID` is always set and unauthenticated requests already failed with `401`. |
| **Endpoint & method matching** | Must duplicate URI/HTTP-method matching (`POST /api/v1/swipes`, regex `/api/v1/matches/[^/]+/messages`), risking drift with controller annotations, trailing slashes, or context paths. | Matches the exact resolved `HandlerMethod` (`SwipeController#swipe` and `ChatController#send`). Automatically ignores `GET /messages`, `DELETE /matches/{id}`, `/api/v1/auth/**`, `404`, and `405`. |
| **Pre-controller / pre-DB rejection** | Rejects before `DispatcherServlet`. | Rejects inside `HandlerExecutionChain.applyPreHandle()` — strictly **before** `RequestMappingHandlerAdapter` reads/deserializes the JSON body, binds `@PathVariable`, runs `@Valid`, invokes controllers, opens `@Transactional`, or touches PostgreSQL. |
| **Testability with `MockMvc`** | Invisible to `MockMvcBuilders.webAppContextSetup(context).addFilters(jwtAuthFilter)` unless every test manually adds the second filter. | Automatically active in `MockMvcBuilders.webAppContextSetup(context)` via `WebMvcConfigurer`. |

### Decision
Use **Option B: Spring MVC `HandlerInterceptor` (`RateLimitInterceptor`)** registered via `WebMvcConfigurer` on path patterns `"/api/v1/swipes"` and `"/api/v1/matches/*/messages"`, resolving `RateLimitAction` from the `@RateLimited` method annotation on `SwipeController#swipe` and `ChatController#send` (avoiding upward imports from `common.ratelimit` into feature packages and eliminating fragile method-name string matching).

- **Defensive guard:** If `request.getAttribute(CurrentUser.ID)` is unexpectedly `null` (misconfigured test context without `JwtAuthFilter`), fail fast with `IllegalStateException` rather than silently skipping enforcement or throwing `NullPointerException`.

---

## 5. Sequence Diagram

```mermaid
sequenceDiagram
    autonumber
    participant Client
    participant JwtFilter as JwtAuthFilter
    participant MVC as DispatcherServlet
    participant Inter as RateLimitInterceptor
    participant Engine as SlidingWindowRateLimiter
    participant Ctrl as Swipe/Chat Controller & Service
    participant DB as PostgreSQL

    Client->>JwtFilter: POST /api/v1/swipes (Bearer JWT)
    JwtFilter->>JwtFilter: Verify JWT & set CurrentUser.ID
    JwtFilter->>MVC: chain.doFilter()
    MVC->>MVC: HandlerMapping -> SwipeController#swipe
    MVC->>Inter: preHandle(request, response, handlerMethod)
    Inter->>Inter: Resolve RateLimitAction.SWIPE & userId
    Inter->>Engine: tryConsume(userId, SWIPE)

    rect rgb(235, 245, 255)
        Note over Engine: Per-key ConcurrentHashMap.compute(Key(userId, SWIPE))
        Engine->>Engine: Read monotonic nowNanos inside lock
        Engine->>Engine: Evict head entries older than 60s
        Engine->>Engine: Check sustained (36/60s) & burst (12/10s)
    end

    alt Allowed (within both windows)
        Engine->>Engine: Append nowNanos to ring buffer
        Engine-->>Inter: RateLimitDecision(allowed=true, 0)
        Inter-->>MVC: return true
        MVC->>Ctrl: Deserialize, @Valid, invoke controller & service
        Ctrl->>DB: Execute transaction
        DB-->>Ctrl: Commit
        Ctrl-->>Client: 201 Created
    else Rejected (sustained or burst exceeded, or capacity full)
        Engine-->>Inter: RateLimitDecision(allowed=false, retryAfterSeconds)
        Note over Engine: Ring buffer NOT mutated (rejected request consumes 0 quota)
        Inter-->>Client: 429 Too Many Requests + Retry-After + ApiError JSON
        Inter-->>MVC: return false (Controller, Service & DB never invoked)
    end
```

---

## 6. Key Structure & State Transitions

### Key Structure
```java
private record Key(long userId, RateLimitAction action) {}
```
- **Swipe key:** `Key(userId, RateLimitAction.SWIPE)`
- **Message key:** `Key(userId, RateLimitAction.SEND_MESSAGE)` — **match ID is intentionally excluded** so the quota applies globally across all matches for that member (`BR-9`, Issue #16).
- **Isolation:** `(userId, SWIPE)` and `(userId, SEND_MESSAGE)` are completely independent keys; swiping cannot exhaust chat allowance and vice versa. Different `userId`s behind the same IP map to distinct keys (`RL-4`).

### Per-Key State (`WindowState`)
```java
private static final class WindowState {
    private final long[] timestamps; // fixed capacity = sustainedLimit
    private int head;                // index of oldest active timestamp
    private int size;                // active count in [0, sustainedLimit]
    private long lastTimestampNanos; // monotonic guard & idle TTL marker
}
```

### State Transitions

```mermaid
stateDiagram-v2
    [*] --> Absent
    Absent --> Active: First allowed request (if size < maxKeys)
    Absent --> CapacityRejected: New key when active keys == maxKeys (429, Retry-After=1)
    Active --> Active: Allowed request (evict expired head, append nowNanos)
    Active --> Throttled: Burst or sustained limit reached (429, no append)
    Throttled --> Throttled: Additional requests before oldest blocking entry expires (429, no append)
    Throttled --> Active: Blocking entry expires & next request allowed
    Active --> Expired: Idle >= sustainedWindow (all entries aged out)
    Throttled --> Expired: Idle >= sustainedWindow (all entries aged out)
    Expired --> Absent: Removed atomically by cleanup (computeIfPresent -> null)
    Expired --> Active: New request arrives before cleanup (ring buffer empties & records nowNanos)
```

---

## 7. Concurrency Strategy

### Atomic Check-and-Record Without a Global Lock
- State map: `ConcurrentHashMap<Key, WindowState> buckets`.
- Every `tryConsume(userId, action)` executes inside `buckets.compute(key, (k, state) -> ...)`.
- In Java 21 `ConcurrentHashMap`, `compute` acquires **only the per-bin lock** for `key`, providing strict mutual exclusion for that key while allowing unrelated keys to execute in full parallelism—**zero global lock**.

### Critical Section Partitioning

| Executed **OUTSIDE** the per-key lock | Executed **INSIDE** `buckets.compute(key, ...)` |
|---|---|
| `HandlerMethod` → `RateLimitAction` resolution | Reading `long nowNanos = nanoTimeSource.getAsLong()` *(critical!)* |
| Reading `CurrentUser.ID` attribute | Clamping `nowNanos = Math.max(nowNanos, state.lastTimestampNanos)` |
| Opportunistic cleanup trigger check (`AtomicBoolean`) | Evicting expired head timestamps (`nowNanos - ring[head] >= sustainedWindowNanos`) |
| Constructing/writing HTTP `429` JSON response & `Retry-After` header | Checking sustained limit and `O(1)` burst limit |
| Returning control to Spring MVC | Appending `nowNanos` (if allowed) or computing `retryAfterSeconds` (if rejected) |

**Why `nowNanos` MUST be read inside the per-key lock:**
If Thread A read `t = 1000` *outside* the lock, got preempted, and Thread B read and appended `t = 1005` first, then Thread A appending `t = 1000` afterward would break the ring buffer's monotonic-ordering invariant and invalidate the `O(1)` burst-index lookup. Reading `nanoTimeSource` *inside* `compute` guarantees `timestamps` is strictly non-decreasing.

### Scenario Verification
- **Concurrent requests from the same member (at or above limit):** Serialized on `Key(userId, action)` bin lock; if 20 threads race simultaneously on `SWIPE` (burst limit 12), **exactly 12** succeed and **exactly 8** receive `429`.
- **Concurrent message sends across different matches:** `POST /api/v1/matches/10/messages` and `POST /api/v1/matches/20/messages` from the same `userId` resolve to the identical `Key(userId, SEND_MESSAGE)` and serialize atomically against the shared `6 / 10s` and `12 / 60s` limits.
- **Isolation between `(userId, SWIPE)` and `(userId, SEND_MESSAGE)`:** Distinct map keys; zero cross-action contention or quota bleed.
- **Cleanup while requests execute:** Cleanup calls `buckets.computeIfPresent(key, (k, st) -> st.isExpired(nowNanos, sustainedWindowNanos) ? null : st)`. Because `computeIfPresent` acquires the same per-key bin lock, a live request arriving concurrently either runs before removal (refreshing `lastTimestampNanos` so `isExpired` returns `false` and the entry is preserved) or after removal (creating a fresh entry, which is identical to an expired one). **Zero lost writes, zero active-entry corruption.**

---

## 8. Time-Window Semantics and `Retry-After` Calculation

### Monotonic Time Source
- Use an injectable `LongSupplier nanoTimeSource`, wired to `System::nanoTime` in `RateLimitConfig`.
- Monotonic nanoseconds are immune to NTP / wall-clock step adjustments (which could otherwise break `Clock.systemUTC()` elapsed-time checks).
- Unit and integration tests inject a controllable fake monotonic clock (e.g., `AtomicLong`) to advance time deterministically down to the nanosecond—zero `Thread.sleep` flakiness.

### Rolling-Window Expiration Semantics
- A window of duration `W` nanoseconds is half-open: `(nowNanos - W, nowNanos]`.
- An entry at timestamp `t` is **active** inside window `W` iff `nowNanos - t < W`, and **expired** iff `nowNanos - t >= W`.
- Using signed subtraction (`nowNanos - t >= W`) handles `System.nanoTime()` wrap-around safely in Java.

### `O(1)` Dual-Window Check and Exact `Retry-After`
Inside `WindowState.tryConsume(nowNanos, sustainedLimit, sustainedWindowNanos, burstLimit, burstWindowNanos)`:

1. **Evict expired sustained-window entries:**
   ```java
   while (size > 0 && nowNanos - timestamps[head] >= sustainedWindowNanos) {
       head = (head + 1) % timestamps.length;
       size--;
   }
   ```
   *(Amortized `O(1)`: each timestamp is enqueued once and dequeued once.)*

2. **Check sustained window (`O(1)`):**
   ```java
   long sustainedWaitNanos = 0L;
   if (size >= sustainedLimit) {
       sustainedWaitNanos = sustainedWindowNanos - (nowNanos - timestamps[head]);
   }
   ```

3. **Check burst window (`O(1)` direct index lookup — no scan):**
   Because `timestamps` is monotonically non-decreasing, there are `>= burstLimit` entries within `burstWindowNanos` **iff** the `burstLimit`-th most recent entry is within `burstWindowNanos`:
   ```java
   long burstWaitNanos = 0L;
   if (size >= burstLimit) {
       int burstIdx = (head + size - burstLimit) % timestamps.length;
       long ageNanos = nowNanos - timestamps[burstIdx];
       if (ageNanos < burstWindowNanos) {
           burstWaitNanos = burstWindowNanos - ageNanos;
       }
   }
   ```

4. **Combine simultaneous violations & round `Retry-After`:**
   ```java
   long waitNanos = Math.max(sustainedWaitNanos, burstWaitNanos);
   if (waitNanos > 0L) {
       long retryAfterSeconds = Math.max(1L, (waitNanos + 999_999_999L) / 1_000_000_000L);
       return RateLimitDecision.reject(retryAfterSeconds); // ring buffer untouched
   }
   int tail = (head + size) % timestamps.length;
   timestamps[tail] = nowNanos;
   size++;
   lastTimestampNanos = nowNanos;
   return RateLimitDecision.allow();
   ```

**Why this guarantees `RL-5` recovery:**
- `waitNanos = max(sustainedWaitNanos, burstWaitNanos)` satisfies **both** windows simultaneously when both are exceeded.
- Ceiling division `(waitNanos + 999_999_999L) / 1_000_000_000L` ensures `retryAfterSeconds * 1e9 >= waitNanos`, so a client waiting `Retry-After` seconds arrives at `now' >= blockingTimestamp + W` and will not retry prematurely.
- `Math.max(1L, ...)` guarantees `Retry-After` is always a positive integer delta-seconds (`>= 1`, RFC 9110 §10.2.3).

---

## 9. Memory Lifecycle, Eviction, and Restart Semantics

### Memory Budget
| Key type | Ring buffer | Total per-key estimate (64-bit JVM w/ compressed OOPs) | At `maxKeys = 50,000` |
|---|---:|---:|---:|
| `(userId, SWIPE)` | `long[36]` (288 B) | ~392 B | ~19.6 MB |
| `(userId, SEND_MESSAGE)` | `long[12]` (96 B) | ~200 B | ~10.0 MB |

Compared against the fixed Kaggle JVM heap (`-Xmx2g`), `maxKeys = 50,000` caps worst-case rate-limiter heap usage to **≤ 20 MB (< 1% of heap)** while comfortably accommodating the full 50,000-user benchmark fixture.

### Inactive-Key Expiration & Two-Tier Cleanup
- **Expiration rule:** A key is inactive/expired once `nowNanos - state.lastTimestampNanos >= sustainedWindowNanos` (60 s). At that point all timestamps in the ring buffer have aged out; removing the key loses zero quota state.
- **Tier 1 — Periodic / amortized sweep:** A non-blocking opportunistic sweep triggers when `nowNanos - lastCleanupNanos >= cleanupIntervalNanos` (default `60 s`), guarded by `AtomicBoolean cleanupInProgress` so at most one thread sweeps while all request threads continue unimpeded. Sweeping iterates keys and removes expired entries via race-free `buckets.computeIfPresent`.
- **Tier 2 — On-demand sweep at capacity:** When a **new** key arrives and `buckets.size() >= maxKeys`, the limiter synchronously attempts an expired-key sweep (bounded to reclaim inactive slots) before deciding capacity exhaustion.

### Capacity Exhaustion Behavior (No Silent Active-Entry Bypass)
If a **brand-new** key arrives and `buckets.size() >= maxKeys` **even after reclaiming all expired keys** (meaning `maxKeys` distinct active keys are all within their 60 s window):
- **Do NOT evict an active entry.** Evicting active entries (e.g., via LRU) would allow an attacker to flush active rate-limit state and bypass quotas.
- **Fail closed for the untracked new key:** Return `RateLimitDecision.reject(1)` (`HTTP 429 Too Many Requests`, `Retry-After: 1`) without inserting the new key into `buckets`, and log a rate-limited warning.
- **Existing tracked keys continue uninterrupted:** Any key already in `buckets` is checked normally without triggering the capacity cap.
- *Note on `ConcurrentHashMap.size()`:* Because `mappingCount()` is an estimate under concurrency, an explicit `AtomicInteger activeKeyCount` incremented on insertion and decremented on removal inside `compute` / `computeIfPresent` (or checking `activeKeyCount.get() >= maxKeys` on new-key insertion via a tiny CAS reservation before allocating `WindowState`) guarantees a strict `<= maxKeys` upper bound without a global lock!

### Application Restart & Disable/Re-enable Semantics
- **Restart:** All counters reside strictly in JVM memory and **reset to zero on application restart**. Exposure is bounded to at most one `60 s` window per restart. This is an explicit, accepted single-instance trade-off (`NFR-R3`: zero DB writes, no Redis).
- **Disable / Re-enable:** Controlled by `app.rate-limit.enabled` (immutable startup config property, matching `JwtProperties`). Disabling requires restart; when `enabled = false`, `RateLimitInterceptor` is not registered—zero runtime overhead and exact Phase 1 behavior. Re-enabling starts with clean empty windows.

---

## 10. HTTP Contract and Configuration Design

### HTTP 429 Response Contract (`FR-14`)
Matches [`ApiError.java`](../../../heartlink/src/main/java/com/example/heartlink/common/error/ApiError.java) and [`JwtAuthFilter.java`](../../../heartlink/src/main/java/com/example/heartlink/common/security/JwtAuthFilter.java#L46-L51):
- **HTTP Status:** `429 Too Many Requests`
- **Headers:**
  - `Retry-After: <integer delta-seconds >= 1>` (RFC 9110 §10.2.3)
  - `Content-Type: application/json;charset=UTF-8`
- **Body:**
  ```json
  {"error":{"code":"RATE_LIMIT_EXCEEDED","message":"Too many requests. Retry after 4 seconds."}}
  ```
  *(Serialized safely via Jackson `ObjectMapper` or structured `ApiError`, ensuring exact parity with `GlobalExceptionHandler`.)*

### Configuration (`application.properties` & Environment Overrides)
Follows the existing `app.*` `@ConfigurationProperties` `record` convention ([`JwtProperties.java`](../../../heartlink/src/main/java/com/example/heartlink/common/security/JwtProperties.java)):

```properties
# Rate limiting (Phase 2 synthetic demo defaults — NOT production-approved quotas)
app.rate-limit.enabled=${RATE_LIMIT_ENABLED:true}
app.rate-limit.max-keys=${RATE_LIMIT_MAX_KEYS:50000}
app.rate-limit.cleanup-interval=${RATE_LIMIT_CLEANUP_INTERVAL:60s}

app.rate-limit.swipe.sustained-limit=36
app.rate-limit.swipe.sustained-window=60s
app.rate-limit.swipe.burst-limit=12
app.rate-limit.swipe.burst-window=10s

app.rate-limit.message.sustained-limit=12
app.rate-limit.message.sustained-window=60s
app.rate-limit.message.burst-limit=6
app.rate-limit.message.burst-window=10s
```

### Startup Validation (Fail-Fast)
In `RateLimitProperties` compact constructors (runs at Spring Boot startup whenever bound):
- `maxKeys >= 1`
- `cleanupInterval != null && !cleanupInterval.isNegative() && !cleanupInterval.isZero()`
- For both `swipe` and `message`:
  - `sustainedLimit >= 1` and `sustainedLimit <= 10_000` (protects ring-buffer memory)
  - `burstLimit >= 1` and `burstLimit <= sustainedLimit`
  - `sustainedWindow > 0`, `burstWindow > 0`, and `burstWindow <= sustainedWindow`
- Any violation fails application startup immediately with a clear `IllegalArgumentException` (never silently falls back or disables protection).

### Compatibility With Existing Tests and Baseline Benchmarks
- **`Phase1ApiTests.java` (verified critical finding):** [`Phase1ApiTests.java:121-135`](../../../heartlink/src/test/java/com/example/heartlink/Phase1ApiTests.java#L121-L135) sends **7 `POST /api/v1/matches/{matchId}/messages` requests** from user `a` in `< 1 s` (6 malformed bodies + 1 valid body), which would hit the `6 / 10 s` burst limit when pre-validation counting is active. Therefore, `Phase1ApiTests` sets `"app.rate-limit.enabled=false"` in its `@SpringBootTest(properties = ...)` to preserve Phase 1 functional regression isolation, while dedicated rate-limit integration tests run with `app.rate-limit.enabled=true`.
- **Kaggle S1–S7 baseline benchmarks:** Existing stress scenarios (notably `S7b_send_hot_match`, where 2 users send thousands of messages in 30 s expecting `ok=(201,)`) can run with `RATE_LIMIT_ENABLED=false` for baseline controls and `RATE_LIMIT_ENABLED=true` for the dedicated Phase 2 rate-limit scenarios (`RL-1a`–`RL-5` + mixed-load overhead).

---

## 11. Test Strategy and Seams

Tests exercise the **same seams** production callers use—avoiding internal mocking:
1. **Pure unit tests (`SlidingWindowRateLimiterTests`)** against `SlidingWindowRateLimiter` with an injectable fake `LongSupplier` monotonic clock (fast, deterministic, zero Spring context).
2. **Real multithreaded concurrency tests** (inside `SlidingWindowRateLimiterTests` using `ExecutorService` + `CyclicBarrier`).
3. **Spring WebMVC / HTTP integration tests (`RateLimitInterceptorTests` / `RateLimitApiTests`)** using `MockMvc` + `JwtAuthFilter` + `RateLimitInterceptor` + real/mocked service beans to verify zero service/DB invocation after `429` and full HTTP contract.
4. **Kaggle 3-run benchmark validation** (`RL-1a`–`RL-5` + mixed-load chat/read p95 impact per Issue #16).

### Complete Mapping of Required Test Cases

| # | Required Test Case | Test Layer & Seam | Verification |
|---|---|---|---|
| 1 | **Sustained limit boundary** | Unit (`SlidingWindowRateLimiter`) | Paced within burst limit (`<= 12/10s` swipe; `<= 6/10s` msg): 36th swipe / 12th msg allowed; 37th / 13th rejected with `429`. |
| 2 | **Burst limit boundary** | Unit | Rapid requests within 10 s: 12th swipe / 6th msg allowed; 13th / 7th rejected with `429`. |
| 3 | **Rolling-window boundary behavior** | Unit (fake monotonic clock) | Send 12 swipes at `t = 9.0s`, advance to `t = 10.5s` (1.5 s later): 13th is **rejected** (proving no fixed-window 2× bypass); advance to `t = 19.0s`: succeeds. |
| 4 | **Concurrent requests at exact limit** | Real concurrency (`CyclicBarrier`, 12 / 6 threads) | All 12 concurrent swipes (or 6 concurrent messages) succeed; 0 rejected. |
| 5 | **Concurrent requests exceeding limit** | Real concurrency (`CyclicBarrier`, 32 threads) | Exactly 12 swipes (or 6 messages) allowed; remaining 20 (or 26) rejected with `429`; never exceeds limit. |
| 6 | **Isolation between different members** | Unit + HTTP (`MockMvc` same `127.0.0.1`) | Member A hits `429` (`RL-3a`/`RL-3b`); Member B behind same IP gets `100%` `201` (`RL-4`). |
| 7 | **Global message quota across matches** | HTTP (`MockMvc`) + Concurrency | Member A sends 3 messages to `matchId=1` and 3 to `matchId=2` in <10 s → 7th message to `matchId=3` returns `429`. |
| 8 | **Exclusion of GET and public auth endpoints** | HTTP (`MockMvc`) | Exhaust swipe + message limits for Member A; verify `GET /api/v1/matches/{id}/messages`, `GET /api/v1/recommendations`, `GET /api/v1/matches`, and `POST /api/v1/auth/login` are never rate-limited. |
| 9 | **`Retry-After` calculation** | Unit (fake clock) | Verify burst-only violation, sustained-only violation, simultaneous violation (`max(sustained, burst)`), sub-second rounding (`>= 1`), and non-mutation of window on rejected retries. |
| 10 | **Recovery after expiration** | Unit + HTTP (`MockMvc` + fake clock) | Trigger `429`, read `Retry-After = R`, advance clock by `R` seconds → next request returns `201` (`RL-5`). |
| 11 | **Memory expiration and cleanup** | Unit (fake clock) | Record entries for N keys, advance clock `>= 60 s`, trigger `evictExpired()` / next request → `trackedKeyCount()` drops to 0; concurrent cleanup + `tryConsume` loses no active keys. |
| 12 | **Capacity behavior (`maxKeys`)** | Unit (`maxKeys = 2`) | Fill 2 active keys → 3rd distinct key rejected (`429`, `Retry-After: 1`) without evicting keys 1 or 2; advance clock `>= 60 s` → expired keys reclaimed and 3rd key succeeds. |
| 13 | **Application restart behavior** | Unit / fresh Spring context | Exhaust quota on instance 1, create new `SlidingWindowRateLimiter` (simulating restart) → quota starts empty and requests succeed. |
| 14 | **Disabled limiter behavior** | Spring integration (`app.rate-limit.enabled=false`) | Send >24 swipes and >12 messages in 1 s → `0` `429` responses; `RateLimitInterceptor` bean/registration absent; `Phase1ApiTests` passes unchanged. |
| 15 | **No service/DB execution after rejection** | HTTP (`MockMvc` with spy/mock `SwipeService` & `ChatService`) | Send 13 swipes (or 7 messages) → verify `SwipeService.swipe` invoked **exactly 12 times** (or `ChatService.send` **exactly 6 times**), proving rejected requests never reach service or PostgreSQL (`NFR-R3`). |

---

## 12. Performance Risks and Trade-offs

| Risk / Trade-off | Impact | Mitigation |
|---|---|---|
| **In-memory state lost on restart** | Up to one 60 s window of rate-limit history resets during restarts. | Explicitly documented and accepted for single-instance Phase 2 (`NFR-R3`); no DB writes or Redis. |
| **Fail-closed on `maxKeys` exhaustion** | If >50,000 distinct members are active within a single 60 s window, brand-new untracked keys receive `429` (`Retry-After: 1`) until expired keys clear. | Default `maxKeys = 50,000` covers the entire 50,000-user benchmark population; protects heap and prevents active-key bypasses; tunable via `RATE_LIMIT_MAX_KEYS`. |
| **Per-key memory scales with `sustainedLimit`** | Ring buffer allocates `8 * sustainedLimit` bytes per active key. | At `36` and `12`, worst-case heap is ≤ 20 MB; startup validation caps `sustainedLimit <= 10,000`. |
| **Opportunistic sweep latency spike on one thread** | If `50,000` keys expire simultaneously, the single thread triggering periodic cleanup scans 50k map entries (~1–3 ms). | Guarded by `AtomicBoolean` (only one thread ever sweeps; other threads do not block); can be moved to a lightweight scheduled thread (`@Scheduled` or daemon `ScheduledExecutorService`) if Kaggle p99 benchmarks show any sweep tail latency. |
| **Pre-validation counting on malformed requests** | Authenticated clients sending invalid payloads consume quota (intentional bot-spam protection), which affects `Phase1ApiTests` lines 121–135. | `Phase1ApiTests` disables rate limiting explicitly (`app.rate-limit.enabled=false`); dedicated `RateLimitApiTests` verify pre-validation rejection. |

---

## 13. Traceability

| Source | Requirement / Scenario | Addressed In |
|---|---|---|
| [`requirements.md`](../analysis/requirements.md) | `BR-9` (per-member, per-action limits; normal members unblocked) | §1, §6, §10 |
| [`requirements.md`](../analysis/requirements.md) | `FR-14` (`429` + `Retry-After`) | §8, §10 |
| [`requirements.md`](../analysis/requirements.md) | `NFR-R1` (`≤ 0.1%` false rejections on modeled normal) | §2, §8, §11 |
| [`requirements.md`](../analysis/requirements.md) | `NFR-R2` (`≥ 3×` modeled normal peak) | §1, §10 |
| [`requirements.md`](../analysis/requirements.md) | `NFR-R3` (no per-request DB counter writes on hot path) | §3, §4, §11 (#15) |
| [`requirements.md`](../analysis/requirements.md) | `NFR-R4` (benchmark normal + abusive burst) | §10, §11 |
| [`requirements.md`](../analysis/requirements.md) | `NFR-P3` (chat/read p95 mixed-load budget) | §4, §7, §11 |
| [`rate-limit-evidence-and-model.md`](../analysis/rate-limit-evidence-and-model.md) | `RL-1a`–`RL-5`, Privacy & Issue #17 Handoff | §1, §2, §6, §8, §10, §11 |
| GitHub Issue #17 | Single-instance limiter, `429` + `Retry-After`, disableable/revertible, restart semantics | §1–§12 |
