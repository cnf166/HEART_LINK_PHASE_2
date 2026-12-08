# Rate-limit evidence and modeled request profiles

Status: **Proposed synthetic model for Phase 2 review — not production evidence and not approved production quotas.**

Related issue: [#16 — Define modeled normal and abusive request-rate profiles](https://github.com/cnf166/HEART_LINK_PHASE_2/issues/16)

## 1. Decision

The repository does not contain an approved privacy-safe production dataset with per-member request timestamps or per-member rate distributions. The team also confirmed in [the scope-update comment on issue #16](https://github.com/cnf166/HEART_LINK_PHASE_2/issues/16#issuecomment-7349803266) that no real per-member request-rate data is available.

Therefore:

- Do not claim that any rate in this document represents observed Heartlink members.
- Use the profiles below only as explicit synthetic assumptions for the Phase 2 demo and repeatable tests.
- Keep account-level and IP-level conclusions separate. A shared IP can represent multiple members; this model defines account-level limits only.
- Revisit the model when approved privacy-safe production aggregates become available.

## 2. What the repository currently proves

| Source | What it establishes | What it does not establish |
|---|---|---|
| [Benchmark notebook](../../../heartlink/benchmark/heartlink_kaggle_bench.ipynb) | It creates synthetic users and controlled workload scenarios. S2 measures concurrent swipe load; S6 runs mixed sessions; S7 measures chat send/read/polling load. | Per-member real-world request rates, p99 member behavior, user burst distributions, or normal-versus-abusive labels. |
| [README](../../../README.md) | The product supports swipe and chat; chat is currently client polling. | Actual usage frequency or a legitimate-user baseline. |
| [SwipeController](../../../heartlink/src/main/java/com/example/heartlink/swipe/SwipeController.java) and [SwipeService](../../../heartlink/src/main/java/com/example/heartlink/swipe/SwipeService.java) | The swipe operation is `POST /api/v1/swipes`; authenticated `userId` is available to the service. | Request-rate telemetry or rate limiting. |
| [ChatController](../../../heartlink/src/main/java/com/example/heartlink/chat/ChatController.java) and [ChatService](../../../heartlink/src/main/java/com/example/heartlink/chat/ChatService.java) | Sending a message is `POST /api/v1/matches/{matchId}/messages`; authenticated `userId` is available. | Message-frequency telemetry or rate limiting. |
| [Phase 2 requirements](requirements.md), BR-9 and NFR-R1–R5 | The team requires per-member, per-action protection and explicitly documents the absence of real usage data. | Actual rates to use as production quotas. |

The benchmark's RPS and concurrency values are system-load measurements produced by a test harness. They must not be relabeled as member behavior. In particular, the S2 random-target swipe workload and S6 mixed-session loop are not calibrated against a measured distribution of human think time.

## 3. Modeled normal-member profile

The following is a deliberately simple starting profile for testing. Rates are **assumptions**, chosen to model an active member's interaction rather than inferred from traces. They must be reviewed by the team/product owner before being described as product policy.

| Action | Endpoint | Modeled sustained activity | Modeled peak burst (10 s) | Rationale for the assumption |
|---|---|---:|---:|---|
| Swipe | `POST /api/v1/swipes` | 12 requests / 60 s | 4 requests / 10 s | A member browses profiles and makes a decision every few seconds; a short burst allows several quick decisions without implying machine-scale traffic. |
| Send message | `POST /api/v1/matches/{matchId}/messages` | 4 messages / 60 s | 2 messages / 10 s | A member normally composes messages more slowly than swipes, while a short exchange can produce a small burst. |

These are request-shaping assumptions, not claims about average, p99, or maximum behavior of actual members. The model intentionally keeps swipe and message actions independent.

## 4. Candidate limits for the demo

Apply a minimum 3× multiplier to both sustained and burst dimensions of the modeled profile:

| Action | Modeled sustained | Candidate sustained cap (3×) | Modeled burst / 10 s | Candidate burst cap / 10 s (3×) |
|---|---:|---:|---:|---:|
| Swipe | 12 / 60 s | **36 / 60 s** | 4 | **12** |
| Send message | 4 / 60 s | **12 / 60 s** | 2 | **6** |

Interpretation:

- These caps are candidate demo settings for #17, not production recommendations.
- Enforce independently per authenticated member and per action.
- A request that exceeds either the sustained or burst cap should receive HTTP 429 and a positive `Retry-After` header, as required by FR-14.
- This document does not prescribe the limiter implementation or storage mechanism; that belongs to #17.
- Do not add an IP-wide member quota based on this issue. Shared-IP behavior needs separate evidence and policy review.

## 5. Test profiles for #17

The limiter implementation should be evaluated against at least these deterministic profiles:

| Scenario | Swipe workload | Message workload | Expected result |
|---|---|---|---|
| Modeled normal | Stay within 12 / 60 s and 4 / 10 s | Stay within 4 / 60 s and 2 / 10 s | No systematic rejection; false-positive rate ≤ 0.1% over the modeled-normal request set. |
| Sustained abuse | Offer at least 72 / 60 s from one member | Offer at least 24 / 60 s from one member | Requests above the candidate sustained cap are rejected with 429. |
| Burst abuse | Offer at least 24 / 10 s from one member | Offer at least 12 / 10 s from one member | Requests above the candidate burst cap are rejected with 429. |
| Account isolation | Two member accounts behind the same test client/IP | Same | One member reaching a cap must not consume the other member's account-level allowance. |
| Recovery | Stop sending after a 429 and wait for the advertised retry interval | Same | A later request succeeds once the limiter's policy allows it. |

Run each scenario with deterministic request schedules and multiple independent runs. Record the profile, request totals, accepted/rejected totals, false-positive rate, response codes, `Retry-After`, and latency. Do not include message content, email, raw IP, JWT, or other direct identifiers in committed artifacts; use synthetic account labels in reports.

## 6. What remains unknown

- Actual legitimate per-member p50/p95/p99 rates and burst durations for swipe and message.
- Whether heavy legitimate users need materially higher allowances than the proposed synthetic profile.
- Whether product policy needs separate limits for other operations or IP-level abuse controls.
- Whether the proposed demo settings are acceptable to the product owner.

A future evidence-based revision requires an approved data owner, purpose, retention policy, privacy review, and aggregate export containing action, time bucket, and pseudonymous member grouping. Do not collect message text or direct identifiers for this purpose.

## 7. Handoff

- **#16 output:** this documented synthetic model, candidate 3× limits, and a test contract.
- **#17 input:** implement per-member/per-action enforcement using the candidate caps, then execute the test profiles and attach measured results.
- **Production rollout:** blocked until the assumptions are reviewed and actual privacy-safe usage evidence or explicit product-owner approval supports the policy.
