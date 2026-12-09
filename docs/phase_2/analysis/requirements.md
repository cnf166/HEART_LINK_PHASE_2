# Heartlink Phase 2 — Problem Statement and Business Requirements

Status: **Draft for team review**. Every item marked **ASSUMPTION** needs confirmation from the team before design starts.

Sources: [README](../../../README.md), [chat doc](../../../heartlink/docs/chat.md), [Phase 1 evaluation](../../../heartlink/docs/Evaluation-Phase1-v1.0.pdf), Nov 15 meeting notes, Phase 1 source code.

---

## 1. Problem statement

Heartlink is a dating app backend: users browse profiles, like or pass, get matched when the like is mutual, and chat with their matches.

Phase 1 works functionally, but measurements show that some features get slower or waste resources as data and traffic grow:

| # | Problem (user's view) | Phase 1 evidence |
|---|---|---|
| P1 | Users who have swiped a lot wait longer to see new profiles. | At 20,000 past swipes: 170 req/s, p95 67 ms, vs. 2,038 req/s for a new user (12× slower). |
| P2 | Liking a popular profile is slower than liking an ordinary one, and popular profiles slow down overall swiping. | When 39% of likes target 10 profiles: −14% throughput, p95 for popular profiles +34%. |
| P3 | Heavy swiping can slow down unrelated features such as chat. | Not measured. Swipes waiting on locks hold database connections (pool of 10). |
| P4 | Open chats cost server resources even when nobody is typing. | 1,000 open chats → 499 req/s and ~0.78 CPU core, all reloading unchanged messages. |
| P5 | A user on a bad network who resends a message may create a duplicate the other person sees. | Each chat send creates a new message; no duplicate detection. |
| P6 | A bot with a valid account can swipe or message without limit and degrade service for everyone. | No rate limit exists. |

**Phase 2 goal:** fix the problems above that matter to the business, within the existing single-application, single-database architecture, without breaking any Phase 1 behavior, and prove each fix with before/after measurements.

## 2. Scope

**In scope**
- Database access performance: queries, locking, connection usage.
- Chat update delivery cost.
- Duplicate chat messages on retry.
- Abuse protection (rate limiting), with limits designed in this phase (no real usage data exists).

**Out of scope**
- New user-facing features (photos, filters by age/location/interests, read receipts, message edit/delete).
- Changing the recommendation ranking (stays ordered by user ID).
- Multiple application instances, microservices, Redis or other new infrastructure. **ASSUMPTION:** the Nov 15 meeting listed Redis pub/sub; this document assumes it is dropped because only one instance runs.
- Production deployment, security hardening beyond Phase 1.

## 3. Actors

| Actor | Description |
|---|---|
| Member | A registered user who browses, swipes, matches and chats. |
| Abusive client | A bot or script using a valid member account to send requests at an abnormal rate. |
| Team / evaluator | Runs benchmarks and judges whether Phase 2 met its targets. |

## 4. Business rules

These describe what the product must do, independent of implementation.

| ID | Rule |
|---|---|
| BR-1 | A member never sees themselves or a profile they already liked or passed in recommendations. A member who liked you still appears until you swipe them. |
| BR-2 | A member can swipe each other member at most once. A swipe cannot be undone. |
| BR-3 | A match exists exactly when two members have liked each other. It is created at the moment of the second like, regardless of how much time passed since the first. |
| BR-4 | A mutual like must always produce a match, even if both likes arrive at the same moment. There must never be two matches for the same pair. |
| BR-5 | When a match is created, both members are notified. The member who swiped second learns immediately (swipe response). The other member sees the notification the next time they are online, or immediately if connected. |
| BR-6 | Only the two members of an active match can send or read its messages. |
| BR-7 | Either member can cancel a match. After cancellation, no new messages can be sent or read; history is kept. The pair cannot match again. |
| BR-8 | One send action by the member produces exactly one visible message, even if the network forces the app to resend it. |
| BR-9 | Normal members must never be blocked by rate limiting. Limits apply per member account and per action (swipe, message). Because no real usage data exists, the limits are designed in Phase 2 from a modeled normal-member behavior and documented with their rationale. |
| BR-10 | Notifications remain readable after a match is cancelled. |

**Business priorities** (drives what Phase 2 fixes first):

| Priority | Rule / problem | Reason |
|---|---|---|
| Must | BR-4 (no lost match) | A lost match is a lost core outcome of the product. |
| Must | P1 (slow recommendations for active users) | Most active users are the most valuable; they hit the slowest path. |
| Must | P2/P3 (popular profiles slow swiping and other features) | Popular profiles are normal in dating apps; one hot profile should not slow everyone. |
| Should | P4 (chat polling cost) | No user-visible slowness today, but cost grows with every open chat. |
| Should | P5 / BR-8 (duplicate messages) | Visible to the other person; looks broken. |
| Should | P6 / BR-9 (rate limiting) | Protects the service from bots; limits are designed in this phase since no real usage data exists. |
| Won't | Swipe retry returning the original result | A retried swipe is already safe (BR-2 prevents duplicates). The match and notification exist regardless of whether the response arrived. |

## 5. Functional requirements

Phase 1 behavior that must be preserved. Phase 2 only adds FR-12 and FR-13.

| ID | Requirement | Rules |
|---|---|---|
| FR-1 | Register with email and password; log in to receive an access token (1 h) and refresh token (7 d); refresh rotates the refresh token; logout revokes it. | — |
| FR-2 | View and edit own name and bio. | — |
| FR-3 | Get up to 50 (default 20) recommended profiles. | BR-1 |
| FR-4 | Like or pass a profile. | BR-2 |
| FR-5 | On the second mutual like, create the match and one notification for each member; return match info in the swipe response. | BR-3, BR-4, BR-5 |
| FR-6 | List own active matches (paginated). | — |
| FR-7 | Cancel a match. | BR-7 |
| FR-8 | Send a text message (1–2,000 characters, not blank) in an active match. | BR-6, BR-7 |
| FR-9 | Read message history, newest first, paginated backward. | BR-6, BR-7 |
| FR-10 | Read notification history (paginated). | BR-10 |
| FR-11 | Receive match notifications live while connected (SSE). | BR-5 |
| FR-12 *(new)* | Get only messages newer than what the app already has, or receive them pushed, so an idle chat costs almost nothing. | BR-6 |
| FR-13 *(new)* | Resending the same message (same client-generated ID) returns the original message instead of creating a new one. | BR-8 |
| FR-14 *(new)* | Requests over the per-member limit are rejected with HTTP 429 and a `Retry-After` header. | BR-9 |

## 6. Non-functional requirements

### 6.1 Correctness (must hold in every test run)

| ID | Requirement |
|---|---|
| NFR-C1 | No lost match and no duplicate match under concurrent mutual likes (BR-4). |
| NFR-C2 | No duplicate visible message on retry (BR-8). |
| NFR-C3 | No recommendation of self or already-swiped profiles (BR-1). |
| NFR-C4 | No access to messages by non-members or after cancellation (BR-6, BR-7). |
| NFR-C5 | No deadlocks; error/timeout rate < 0.1% under all benchmark loads. |

### 6.2 Performance

Measured on the Phase 1 benchmark environment (Kaggle, 4 vCPU / 32 GB, app + database + load generator on one machine, 50,000 users). **ASSUMPTION:** the targets below come from the GitHub issues (#5, #7, #9, #11), which cite an "approved spec" not available in the repo. Roughly, they ask to halve the Phase 1 slowdown.

| ID | Problem | Phase 1 | Target |
|---|---|---|---|
| NFR-P1 | Recommendations at 20,000 past swipes, 8 clients | p95 67 ms, SQL 14.7 ms, 170 req/s | p95 ≤ 35 ms, SQL ≤ 7.5 ms, ≥ 340 req/s; no regression for new users |
| NFR-P2 | Swipes with popular-profile skew (Zipf 1.2), 32 clients | 1,119 req/s, popular p95 55 ms, −14% vs uniform | ≥ 1,235 req/s, popular p95 ≤ 45 ms, ≤ 5% loss vs uniform |
| NFR-P3 | Other features under heavy swiping (mixed load) | not measured | p95 of chat/recommendation/match/notification rises ≤ 20% vs isolated; DB connection wait p95 ≤ 50 ms |
| NFR-P4 | Chat updates for 1,000 open idle chats | 499 req/s, ~0.78 CPU core | ≤ 100 DB reads/s per 1,000 idle chats; new message visible to the other member within 2 s (p95) |
| NFR-P5 | Swipe write ceiling (uniform, 16–32 clients) | ~1,350–1,400 req/s | no regression |

### 6.3 Rate limiting

No approved production per-member request-rate dataset is present in the repository as of this analysis. The Kaggle benchmark notebook generates synthetic users and controlled workloads; it is suitable for repeatable system-performance experiments, not evidence of legitimate-member behavior.

| ID | Requirement |
|---|---|
| NFR-R1 | Evaluate false-positive rejection only against an explicitly documented modeled-normal profile. Report it as a model-relative result, never as a production-user rate. |
| NFR-R2 | Define separate modeled-normal behavior profiles for swipe and message operations (sustained rate, burst size, and burst duration), with assumptions and rationale. Candidate limits are design hypotheses for team/product-owner review, not production quotas. |
| NFR-R3 | The limiter must not add database writes to the request hot path. |
| NFR-R4 | Benchmark modeled-normal traffic and clearly labeled abusive bursts. Report acceptance/rejection and latency separately for each profile. |
| NFR-R5 | Do not claim that the modeled profiles represent actual members until approved privacy-safe production aggregates are supplied and reviewed. |

**Endpoint scope:** swipe requests use `POST /api/v1/swipes`; chat message sends use `POST /api/v1/matches/{matchId}/messages`. Account-level and IP-level conclusions must remain separate: shared IP addresses can represent multiple members.

**Evidence boundary:** the benchmark notebook seeds synthetic accounts and runs controlled load profiles. Its RPS, concurrency, latency, and error outputs describe the test workload and system response only. They cannot establish real-member p99 rates or burst distributions. Do not use Kaggle benchmark rates, generated data, or arbitrary assumptions as production traffic evidence.

## 6.4 Measurement rules

- Each result is the median of 3 independent runs, reported with range.
- A metric within 5% of its target, or whose range crosses the target, is re-run.
- Every run records the exact commit and benchmark settings.
- Any correctness failure (6.1) invalidates the run.

## 7. Constraints

- Single Spring Boot application and single PostgreSQL 16 database (Phase 1 architecture).
- Java 21, Spring Boot, Spring Data JPA.
- Benchmark environment fixed as in 6.2; results are relative comparisons, not production guarantees.
- Deadline: week 15 (about 4–4.5 weeks from Nov 15, 2026). Deliverables: optimized code with benchmarks, a comparison report against the Phase 1 baseline, slides.

## 8. Assumptions and open questions

| # | Item | Owner |
|---|---|---|
| A1 | Performance targets in 6.2 are taken from GitHub issues; the "approved spec" they cite must be located or these become the spec. | Team |
| A2 | Redis pub/sub is out of scope (single instance). | Team |
| A3 | Swipe retry returning the original result is not required (Won't). | Team |
| A4 | 20,000 past swipes is a realistic heavy-user case. | Team |
| A5 | Popular-profile skew (Zipf 1.2) is a stress assumption, not measured from real users. | — |
| A6 | No real per-member request rates exist; rate limits are designed in this phase from a modeled normal-member behavior (NFR-R2). | Resolved |
| A7 | A new chat message appearing within at most 2 s (p95) is acceptable (NFR-P4). | Resolved |

## 9. Traceability

| Problem | Rules | Requirements | GitHub issues |
|---|---|---|---|
| P1 | BR-1 | FR-3, NFR-C3, NFR-P1 | #5, #6 |
| P2 | BR-3, BR-4 | FR-5, NFR-C1, NFR-P2, NFR-P5 | #7, #8 |
| P3 | — | NFR-P3 | #9, #10 |
| P4 | BR-6 | FR-12, NFR-P4 | #11, #12 |
| P5 | BR-8 | FR-13, NFR-C2 | #15 (#13 proposed to close) |
| — (swipe retry) | BR-2 | Won't | #14 (proposed to shrink or close) |
| P6 | BR-9 | FR-14, NFR-R1–R4 | #16 (re-scope: design the limits instead of finding data), #17 |
| All | — | 6.1, 6.4 | #18 |
