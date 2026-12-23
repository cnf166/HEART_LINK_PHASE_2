# Heartlink Phase 2 — Rate-Limit Evidence Boundary, Normal-Member Model, and Test Contract

**Status:** Proposed Phase 2 design assumptions for evaluation and demo benchmarking (Issue [#16](https://github.com/cnf166/HEART_LINK_PHASE_2/issues/16)).  
**Not production-approved:** Candidate limits in this document are **synthetic design assumptions for Phase 2 testing**, **NOT** observed production request rates and **NOT** product-owner-approved production quotas. Production rollout requires real, privacy-safe usage evidence and explicit product-owner review.

**Primary sources verified in this repository:**
- [requirements.md](./requirements.md) (`BR-9`, `FR-14`, `NFR-R1`–`NFR-R4`, §2, §3, §6.3, §6.4, §8 A6, §9)
- [SwipeController.java](../../../heartlink/src/main/java/com/example/heartlink/swipe/SwipeController.java) and [SwipeService.java](../../../heartlink/src/main/java/com/example/heartlink/swipe/SwipeService.java)
- [ChatController.java](../../../heartlink/src/main/java/com/example/heartlink/chat/ChatController.java) and [ChatService.java](../../../heartlink/src/main/java/com/example/heartlink/chat/ChatService.java)
- [JwtAuthFilter.java](../../../heartlink/src/main/java/com/example/heartlink/common/security/JwtAuthFilter.java) and [CurrentUser.java](../../../heartlink/src/main/java/com/example/heartlink/common/security/CurrentUser.java)
- [GlobalExceptionHandler.java](../../../heartlink/src/main/java/com/example/heartlink/common/error/GlobalExceptionHandler.java) and [ApiError.java](../../../heartlink/src/main/java/com/example/heartlink/common/error/ApiError.java)
- [heartlink_kaggle_bench.ipynb](https://github.com/cnf166/HEART_LINK_PHASE_2/blob/1080aea8722c4a0d8efeedb9fc90ac4e31c73f6d/heartlink/benchmark/heartlink_kaggle_bench.ipynb) (`CFG`, `S2`, `S4`, `S6`, `S7`)
- [seed.sql](../../../heartlink/seed/seed.sql)
- [RFC 9110 §10.2.3 (`Retry-After`)](https://www.rfc-editor.org/rfc/rfc9110#section-10.2.3)

---

## 1. Data Availability and Evidence Boundary

### 1.1 What the repository proves (observed evidence)

| Finding | Primary source |
|---|---|
| No production request logs, per-member timestamp traces, or legitimate-user p99 distributions exist in the repository. | [requirements.md](./requirements.md) §2, `BR-9`, §6.3, §8 A6; [seed.sql](../../../heartlink/seed/seed.sql) (synthetic seed only); Issue #16 team scope update (`2026-12-02`). |
| No rate limiter currently exists on swipe or chat endpoints. | [SwipeController.java](../../../heartlink/src/main/java/com/example/heartlink/swipe/SwipeController.java), [ChatController.java](../../../heartlink/src/main/java/com/example/heartlink/chat/ChatController.java), [JwtAuthFilter.java](../../../heartlink/src/main/java/com/example/heartlink/common/security/JwtAuthFilter.java), [requirements.md](./requirements.md) §1 P6. |
| Swipe write endpoint is `POST /api/v1/swipes`, accepting `SwipeRequest(targetId, action)` (`like` \| `pass`) and returning `201 Created`. | [SwipeController.java](../../../heartlink/src/main/java/com/example/heartlink/swipe/SwipeController.java#L16-L39), [SwipeService.java](../../../heartlink/src/main/java/com/example/heartlink/swipe/SwipeService.java#L31-L61). |
| Message send endpoint is `POST /api/v1/matches/{matchId}/messages`, accepting `SendMessageRequest(content)` (1–2,000 non-blank chars) and returning `201 Created`. `GET /api/v1/matches/{matchId}/messages` is history reading/polling (tracked separately under P4 / Issues #11–#12) and is not a message-send action. | [ChatController.java](../../../heartlink/src/main/java/com/example/heartlink/chat/ChatController.java#L16-L43), [ChatService.java](../../../heartlink/src/main/java/com/example/heartlink/chat/ChatService.java#L28-L56). |
| Authenticated member identity (`Long userId`) is extracted from `Authorization: Bearer <jwt>` in `JwtAuthFilter` and attached as `CurrentUser.ID` before controllers execute—without querying PostgreSQL. | [JwtAuthFilter.java](../../../heartlink/src/main/java/com/example/heartlink/common/security/JwtAuthFilter.java#L21-L57), [CurrentUser.java](../../../heartlink/src/main/java/com/example/heartlink/common/security/CurrentUser.java#L5-L12). |
| API error responses follow the JSON envelope `{"error":{"code":"...","message":"..."}}`. | [ApiError.java](../../../heartlink/src/main/java/com/example/heartlink/common/error/ApiError.java), [GlobalExceptionHandler.java](../../../heartlink/src/main/java/com/example/heartlink/common/error/GlobalExceptionHandler.java), [JwtAuthFilter.java](../../../heartlink/src/main/java/com/example/heartlink/common/security/JwtAuthFilter.java#L50-L51). |

### 1.2 What the repository cannot prove (explicit limitations)

1. **Real human per-member request rates and bursts:** Because no production telemetry or user-session logs exist, this repository cannot establish actual p50/p95/p99 per-member swipe or chat-send rates, diurnal patterns, or real-world abuse distributions.
2. **Kaggle benchmark is NOT legitimate-user evidence:** [heartlink_kaggle_bench.ipynb](https://github.com/cnf166/HEART_LINK_PHASE_2/blob/1080aea8722c4a0d8efeedb9fc90ac4e31c73f6d/heartlink/benchmark/heartlink_kaggle_bench.ipynb) (`CFG`, `SEED=42`, `N_USERS=50_000`) runs synthetic, zero-think-time load generators (`S2_swipe_uniform` at 1–64 clients, `S4` Zipf 1.2 at 32 clients, `S6_mixed_sessions` looping 1 recommendation + 5 immediate swipes, and `S7a`/`S7b` at 32 clients) colocated on one machine over loopback (`127.0.0.1`). Those numbers measure server throughput/latency under synthetic concurrency, **not** human behavior.
3. **Requirements note (checked against [requirements.md](./requirements.md)):** `requirements.md` defines `BR-9`, `FR-14`, and `NFR-R1`–`NFR-R4` (there is no `NFR-R5` in `requirements.md`; also note a minor editorial lag on line 79 of `requirements.md` which says "Phase 2 only adds FR-12 and FR-13" even though line 96 adds `FR-14 *(new)*`). This document aligns with `BR-9`, `FR-14`, and `NFR-R1`–`NFR-R4` without rewriting `requirements.md`.

### 1.3 Observed evidence vs. synthetic assumptions

| Category | Examples | Status |
|---|---|---|
| **Observed repository evidence** | Endpoint paths, `JwtAuthFilter` `CurrentUser.ID` availability, `ApiError` JSON format, absence of existing limiter, absence of production traces, single-instance Spring Boot + PostgreSQL 16 topology. | Verified from repository files. |
| **Synthetic Phase 2 assumptions** | Modeled normal-member sustained/burst rates, 3× candidate demo limits, modeled normal/abusive benchmark schedules. | **Assumptions only** — clearly labeled `SYNTHETIC` in all test artifacts; not production evidence or approved production quotas. |

---

## 2. Scope: Account-Level vs. IP-Level Rate Limiting

Account-level and IP-level conclusions are kept strictly separate:

### 2.1 Account-level scope (recommended for Phase 2)

- **Key:** `(userId, action)` where `userId` is `CurrentUser.ID` (`Long`) set by `JwtAuthFilter`, and `action` is one of:
  - `SWIPE` → `POST /api/v1/swipes`
  - `SEND_MESSAGE` → `POST /api/v1/matches/{matchId}/messages` (**global per member across all matches**, not per `matchId`, so a bot cannot multiply its sending rate by fanning out across many matches)
- **Why account-level:** Directly matches `BR-9` ("Limits apply per member account and per action (swipe, message)") and `Actors` ("Abusive client: A bot or script using a valid member account"). Because `userId` is verified in `JwtAuthFilter` before controller/service execution, enforcement can happen in-memory at the HTTP/controller boundary **before** touching `SwipeService`, `ChatService`, or PostgreSQL—satisfying `NFR-R3` (no per-request database counter writes on the hot path) and ensuring repeated invalid/duplicate spam from an authenticated bot is blocked before consuming DB connections.

### 2.2 IP-level limitations (out of scope for Issue #16 / #17)

- **Shared-IP false-rejection risk:** Multiple legitimate members routinely share one public IP address (home Wi-Fi, campus/office NAT, mobile carrier-grade NAT). Enforcing per-member quotas at the IP level would penalize innocent members behind a shared IP and violate `BR-9` and `NFR-R1` (≤ 0.1% false rejections).
- **Benchmark loopback artifact:** On the fixed Kaggle environment (4 vCPU / 32 GB, colocated app + PostgreSQL + load generator), every virtual member originates from `127.0.0.1`. IP-level limits would collapse all simulated users into one bucket.
- **Unauthenticated endpoints:** IP-level protection for public `/api/v1/auth/**` endpoints is a separate security/infrastructure concern and is explicitly out of scope for Phase 2 (`requirements.md` §2 Out of scope).

---

## 3. Modeled Normal-Member Behavior (Synthetic Assumptions)

Because no production per-member dataset exists, `NFR-R2` requires defining an explicit normal-member behavior model across two time dimensions for each action:

- **Sustained window (`60 seconds`):** Captures continuous active engagement over one minute of normal human interaction.
- **Burst window (`10 seconds`):** Captures short, natural flurries of rapid actions (e.g., quickly passing a few profiles or sending two consecutive short chat messages) without permitting sustained bot-speed traffic.

### 3.1 Modeled normal profiles *(SYNTHETIC — Design Assumption)*

| Action | Endpoint | Modeled sustained rate (60 s window) | Modeled peak burst (10 s window) | Behavioral rationale |
|---|---|---:|---:|---|
| **Swipe** | `POST /api/v1/swipes` | **12 requests / 60 s** *(avg 1 swipe every 5.0 s)* | **4 requests / 10 s** *(avg 1 swipe every 2.5 s)* | A human browsing profiles reads name/bio and decides like vs. pass at ~1 profile every 5 s over a full minute, with occasional 10 s quick-pass bursts up to 2× that pace. |
| **Send message** | `POST /api/v1/matches/{matchId}/messages` | **4 requests / 60 s** *(avg 1 message every 15.0 s)* | **2 requests / 10 s** *(avg 1 message every 5.0 s)* | A human reading a reply and typing a text message (1–2,000 chars) sustains ~4 messages/min across active chats, with occasional 10 s bursts of two quick back-to-back messages. |

---

## 4. Candidate Phase 2 Demo Limits and 3× Rationale

Per `NFR-R2`, each candidate limit is set to **at least 3×** the modeled normal peak in both sustained and burst dimensions so legitimate members have generous headroom (`BR-9`, `NFR-R1` ≤ 0.1% false rejections) while script/bot traffic is constrained.

### 4.1 Candidate demo limits *(SYNTHETIC — Proposed for Phase 2 Evaluation Only)*

| Action | Key scope | Candidate sustained limit (60 s) | Multiplier vs. modeled sustained | Candidate burst limit (10 s) | Multiplier vs. modeled burst |
|---|---|---:|---:|---:|---:|
| **Swipe** | `(userId, SWIPE)` | **36 requests / 60 s** *(0.60 req/s)* | `36 / 12 = 3.0×` | **12 requests / 10 s** *(1.20 req/s)* | `12 / 4 = 3.0×` |
| **Send message** | `(userId, SEND_MESSAGE)` *(global across matches)* | **12 requests / 60 s** *(0.20 req/s)* | `12 / 4 = 3.0×` | **6 requests / 10 s** *(0.60 req/s)* | `6 / 2 = 3.0×` |

### 4.2 Mathematical and behavioral consistency check

- **Exact 3× compliance (`NFR-R2`):**
  - Swipe sustained: `12 × 3 = 36` req / 60 s ✅
  - Swipe burst: `4 × 3 = 12` req / 10 s ✅
  - Message sustained: `4 × 3 = 12` req / 60 s ✅
  - Message burst: `2 × 3 = 6` req / 10 s ✅
- **Dual-window consistency:**
  - For **Swipe**, `12 req / 10 s` < `36 req / 60 s` < `6 × 12 = 72 req / 60 s`. A member can burst at `1.2 req/s` for 10 s, but cannot sustain `1.2 req/s` for a full minute.
  - For **Send message**, `6 req / 10 s` < `12 req / 60 s` < `6 × 6 = 36 req / 60 s`. A member can burst at `0.6 req/s` for 10 s, but cannot sustain `0.6 req/s` for a full minute.
- **Unambiguous abuse separation:** The abuse test profiles in §5 offer **2× the candidate limits** (**6× modeled normal**), guaranteeing clean separation between normal and abusive behavior regardless of minor timer jitter.
- **Uncertainties preserved:** These values are **proposed Phase 2 demo assumptions**. They have not been validated against real Heartlink user sessions; any production rollout must revisit them with privacy-safe production aggregates and product-owner sign-off.

---

## 5. Deterministic Test Contract for Issue #17

This section defines the deterministic verification and benchmark scenarios that Issue #17 must satisfy. All benchmarked outputs must be tagged `profile_source: "SYNTHETIC_PHASE2_MODEL"` and run on the fixed Kaggle envelope (4 vCPU / 32 GB) using the three-run median/range measurement rule (`requirements.md` §6.4).

### 5.1 Scenario summary

| ID | Scenario | Target action(s) | Offered schedule (per test member) | Total requests / member | Expected acceptance / rejection behavior |
|---|---|---|---|---:|---|
| **RL-1a** | Modeled normal — Swipe | `POST /api/v1/swipes` | 12 req evenly paced across 60 s (1 req every 5.0 s), plus one 10 s normal burst of 4 req (1 req every 2.5 s) inside a separate 60 s window staying ≤ 12 req / 60 s | 24 req (across 2 × 60 s windows) | **0% rejected by HTTP 429** (strictly ≤ 0.1% model-relative false-positive budget per `NFR-R1`). |
| **RL-1b** | Modeled normal — Message | `POST /api/v1/matches/{matchId}/messages` | 4 req evenly paced across 60 s (1 req every 15.0 s), plus one 10 s normal burst of 2 req (1 req every 5.0 s) inside a separate 60 s window staying ≤ 4 req / 60 s | 8 req (across 2 × 60 s windows) | **0% rejected by HTTP 429** (strictly ≤ 0.1% model-relative false-positive budget per `NFR-R1`). |
| **RL-2a** | Sustained abuse — Swipe | `POST /api/v1/swipes` | **≥ 72 req / 60 s** from 1 member (e.g., 72 req paced at 1 req every `0.833 s` across 60 s = 2× candidate sustained limit) | ≥ 72 req / 60 s | At most **36 requests** accepted in any 60 s window; all excess requests (≥ 36) rejected with **HTTP 429** and valid `Retry-After` header. |
| **RL-2b** | Sustained abuse — Message | `POST /api/v1/matches/{matchId}/messages` | **≥ 24 req / 60 s** from 1 member (e.g., 24 req paced at 1 req every `2.5 s` across 60 s = 2× candidate sustained limit, optionally split across ≥ 2 matches to verify global-per-member scoping) | ≥ 24 req / 60 s | At most **12 requests** accepted in any 60 s window across all matches; all excess requests (≥ 12) rejected with **HTTP 429** and valid `Retry-After` header. |
| **RL-3a** | Burst abuse — Swipe | `POST /api/v1/swipes` | **≥ 24 req / 10 s** from 1 member (e.g., 24 req fired at 1 req every `0.40 s` within 10 s = 2× candidate burst limit) | ≥ 24 req / 10 s | At most **12 requests** accepted in the 10 s burst window; remaining ≥ 12 requests rejected with **HTTP 429** and valid `Retry-After` header. |
| **RL-3b** | Burst abuse — Message | `POST /api/v1/matches/{matchId}/messages` | **≥ 12 req / 10 s** from 1 member (e.g., 12 req fired at 1 req every `0.80 s` within 10 s = 2× candidate burst limit) | ≥ 12 req / 10 s | At most **6 requests** accepted in the 10 s burst window; remaining ≥ 6 requests rejected with **HTTP 429** and valid `Retry-After` header. |
| **RL-4** | Account isolation (shared IP) | `POST /api/v1/swipes` and `POST /api/v1/matches/{matchId}/messages` | Two distinct authenticated members (`Member A`, `Member B`) originating from the **same test IP** (`127.0.0.1` or shared client host). `Member A` runs **RL-3a** (or **RL-3b**) until receiving HTTP 429; concurrently, `Member B` runs **RL-1a** (or **RL-1b**). | Member A: ≥ 24 swipe / ≥ 12 msg; Member B: 12 swipe / 4 msg | `Member A` is throttled with **HTTP 429** once over its own limit; `Member B` experiences **0% HTTP 429 rejections** (proving `Member A` does not consume `Member B`'s account-level allowance). |
| **RL-5** | Recovery after 429 (`Retry-After`) | `POST /api/v1/swipes` and `POST /api/v1/matches/{matchId}/messages` | Trigger **HTTP 429** via **RL-3a** (swipe) and **RL-3b** (message). Capture the `Retry-After` header value `R` (integer delta-seconds ≥ 1). Wait `R` seconds (plus small client clock tolerance, e.g., ≤ 0.25 s) and send 1 valid follow-up request. | Burst + 1 recovery request per action | The throttled response includes `Retry-After: <integer seconds>` (RFC 9110 §10.2.3) and `ApiError` JSON body; after waiting `R` seconds, the follow-up request succeeds (**HTTP 201**) without manual intervention. |

### 5.2 Mixed-load & overhead check (for Issue #17 benchmark)

To satisfy `NFR-R3`, `NFR-R4`, and Issue #17's acceptance criteria:
- Run modeled normal traffic (`RL-1a` / `RL-1b` across multiple concurrent virtual members) **simultaneously** with abusive swipe/message bursts (`RL-2a` / `RL-3a` from abusive test accounts) alongside normal chat reads/recommendations.
- Verify no per-request DB counter writes are added (`NFR-R3`) and that chat/read p95 does not regress beyond the mixed-load budget (`NFR-P3`: ≤ 20% increase vs. isolated).

### 5.3 Required metrics to report (for every scenario)

Each run in Issue #17 must record:
- **Metadata:** `commit_sha`, `notebook_revision`, `profile_source: "SYNTHETIC_PHASE2_MODEL"`, scenario ID (`RL-1a`–`RL-5`), window sizes, candidate limits, and hardware envelope (4 vCPU / 32 GB).
- **Counts & rates:** `total_requests`, `accepted_count` (`201`), `rejected_429_count`, `other_error_count`, `accepted_rps`, `rejected_rps`, and `false_positive_pct` (for normal profiles, must be `≤ 0.1%`).
- **Latency & overhead:** `p50_ms`, `p95_ms`, `p99_ms` for accepted requests and for rejected `429` responses, plus before/after limiter overhead on normal traffic and concurrent chat/read p95.
- **Recovery & contention:** Recorded `Retry-After` values (min/median/max seconds), recovery success status after waiting `Retry-After`, JVM CPU/heap impact, and PostgreSQL active connections / SQL write count delta (confirming zero hot-path DB counter writes).
- **Multi-run rule:** Three independent Kaggle runs per benchmark comparison, reported as median and range (`requirements.md` §6.4).

---

## 6. Privacy and Artifact Hygiene Requirements

All experiment artifacts, CSVs, logs, and reports produced under Issues #16 and #17 must obey:

1. **No direct identifiers or user content:** Never record raw message bodies, emails, passwords, JWT bearer tokens, or raw client IP addresses in committed artifacts or benchmark reports.
2. **Aggregate-only reporting:** Report only synthetic test-account IDs (or anonymized scenario roles such as `normal_member_1`, `abusive_member_1`), aggregate request counts, percentiles, and status-code breakdowns.
3. **Explicit synthetic labeling:** Every table, chart, and JSON/CSV artifact generated from these profiles must explicitly state that the traffic is **synthetic** (`SYNTHETIC_PHASE2_MODEL`) and **not** observed production user behavior.
4. **No unauthorized telemetry:** Do not add production traffic logging or telemetry collection without explicit owner approval.

---

## 7. Handoff to Issue #17 (`[Performance] Implement an evidence-based rate limiter`)

Issue [#17](https://github.com/cnf166/HEART_LINK_PHASE_2/issues/17) is unblocked for Phase 2 demo implementation under the following exact contract:

1. **Endpoints in scope:**
   - `POST /api/v1/swipes` → key `(userId, SWIPE)`, candidate demo limits `36 req / 60 s` (sustained) and `12 req / 10 s` (burst).
   - `POST /api/v1/matches/{matchId}/messages` → key `(userId, SEND_MESSAGE)` global across all matches, candidate demo limits `12 req / 60 s` (sustained) and `6 req / 10 s` (burst).
   - All other endpoints (including `GET /api/v1/matches/{matchId}/messages` and `/api/v1/auth/**`) are out of scope.
2. **Enforcement boundary:**
   - Enforce **after `JwtAuthFilter`** (using `CurrentUser.ID`) and **before** `SwipeService` / `ChatService` DB transactions so abusive requests (including invalid/duplicate payloads from an authenticated bot) are rejected without acquiring a PostgreSQL connection (`NFR-R3`).
3. **Counter store & deployment constraint:**
   - Single-instance Spring Boot application (`requirements.md` §7): use an **in-memory** limiter with bounded memory/eviction and configurable limits. Do **not** add Redis, external gateways, or per-request PostgreSQL counter writes (`NFR-R3`).
   - Support disabling/reverting via configuration without altering business data or Phase 1 behavior.
4. **HTTP 429 response contract (`FR-14`):**
   - Status: `429 Too Many Requests`
   - Header: `Retry-After: <integer delta-seconds >= 1>` (RFC 9110 §10.2.3)
   - Body: consistent with [ApiError.java](../../../heartlink/src/main/java/com/example/heartlink/common/error/ApiError.java), e.g., `{"error":{"code":"RATE_LIMIT_EXCEEDED","message":"..."}}`.
5. **Verification:**
   - Pass automated unit/integration tests for `RL-1a`–`RL-5` (boundary, burst, sustained, concurrency, restart behavior, shared-IP account isolation, `Retry-After` recovery).
   - Pass three-run Kaggle benchmark comparisons for normal + abusive mixed load (`NFR-R1`, `NFR-R3`, `NFR-R4`, `NFR-P3`).
6. **Production gate (remains open):**
   - Before any production rollout, replace these synthetic demo assumptions with privacy-safe production rate/burst distributions and obtain explicit product-owner approval of final quotas.
