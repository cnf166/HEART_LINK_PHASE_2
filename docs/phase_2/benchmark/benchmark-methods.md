# Benchmark Methods

Phase 2 uses two benchmark suites. They answer different questions and both are needed.

| Suite | Role | Question |
| --- | --- | --- |
| User simulation | Primary for optimization PRs | How does a change affect members under realistic mixed traffic? |
| Scenario stress suite (S1–S8) | Stress, capacity and acceptance | How far does one feature go under maximum pressure? Does it meet NFR-P1–P5? |

## User simulation

Code: `heartlink/benchmark/bench.py` (seed, runs, report) and `simulate_traffic.ts` (k6 user model), on `harness.py` (setup, build, stack). Run locally with `python bench.py`, or on Kaggle with `bench.ipynb`. Baseline: [liked-first baseline](liked-first-baseline.md).

**Seed.** 50,000 users. Active users are IDs `1..HL_USERS` (default 2,000). Each active user has 3 active matches with 20 messages each, and a PASS history on IDs `1..H`, with H log-uniform in 0–20,000.

**Behavior model.** Each active user repeats a 120-second cycle:

| Activity | Rate |
| --- | --- |
| Swiping (first 70% of the cycle) | One swipe every 2–5 s through the recommendations the app returns; 30% like; refetches when 5 or fewer remain |
| Chatting (last 30% of the cycle) | Opens one of their matches and reads history, polls every 2 s, sends every 20 s with an `idempotency_key` |
| Match list | Every 120 s |
| Notification history | Every 300 s |
| Login and profile read | Every 600 s |
| Token refresh, unmatch | Every hour |
| Profile edit | Every day |
| Notification stream | One SSE connection per user for the whole run |

With `HL_TARGETS=hot`, 20% of swipes go to the 20 highest user IDs (Zipf 1.2), which are outside every seeded history and recommendation page.

**Load and measurement.** Open loop: every request is sent at its scheduled time whether or not earlier ones returned, up to 1,000 requests in flight; requests over that are dropped and counted as errors. 60 s warm-up, 300 s measured, 30 s drain, 3 runs per commit. Each run reports per-endpoint offered and achieved RPS, p50/p95/p99, errors, CPU, connection-pool use and statements over 100 ms, and audits correctness (no missing, orphan, duplicate or non-canonical match; two notifications per match; `pair_likes` consistent with swipes where it exists; no deadlocks).

**Business rules it follows.** Members swipe only profiles they are shown (BR-1); a repeated swipe is expected to return 409 (BR-2); mutual likes create matches and notifications under load (BR-3–BR-5); chat happens only in the member's active matches, and unmatches happen during traffic (BR-6, BR-7); every send carries an idempotency key (BR-8).

**Limits.** The model is a documented assumption, not measured member behavior (NFR-R5). App, database and load generator share one machine. Results describe one load level, not a capacity ceiling.

## Scenario stress suite (S1–S8)

Code: `heartlink/benchmark/stress.py` on `harness.py`, ported from `heartlink_kaggle_bench.ipynb` at `d1d353d` with the same scenarios, levels and driver; S1 adds incoming-likes levels and `findLikers` plans (#27). Run locally with `python stress.py`, or on Kaggle with `stress_bench.ipynb`; `HL_SCENARIOS` picks scenarios (default all). The version used for the [Issue #3 baseline report](benchmark-baseline-report.md) is `heartlink_kaggle_bench.ipynb` at `1080aea` (S1–S7).

| Scenario | Measures |
| --- | --- |
| S1 | Recommendation latency and SQL cost (`findRecommendations`, `findLikers`) at 0–20,000 past swipes (from the start and with cursor `after=H`), and at 100–5,000 incoming swipes (half likes) with 0/50/90% of likers already answered, with and without a partial index for `findLikers`, 8 clients |
| S2 | Swipe throughput with uniform random targets, 1–64 clients |
| S3 | Match correctness under reciprocal, duplicate and star-shaped concurrent likes |
| S4 | Swipe latency with Zipf 1.2 popular targets, 32 clients |
| S5 | Notification stream delay and loss at 100–3,000 connections |
| S6 | Mixed sessions: recommendations, then swiping the first 5 recommended profiles, 8–64 clients |
| S7 | Chat: spread vs single-match sends, history size, polling load, sends racing unmatch |
| S8 | Rate limiter on vs off: normal, burst and sustained traffic (Phase 2, #17) |

Each level runs closed loop (N clients send back to back) for 30 s after a 5 s warm-up, on 50,000 seeded users, 3 runs per commit with commits alternating. S1–S7 run with the rate limiter off.

**Strengths.** Each scenario isolates one problem, so a regression points at its cause. It finds capacity ceilings and worst cases, and S3, S7d check race correctness directly. NFR-P1–P5 are defined on these scenarios.

**Limits.**

1. Closed-loop latency hides queueing: when the server slows down, clients send less, so p95 understates what members would see. Throughput figures are ceilings, not behavior at a given load.
2. S2 and S4 swipe random IDs, which members cannot do (BR-1). They measure the swipe write path, not real swipe traffic.
3. Each scenario runs alone, so it cannot show one feature slowing another (NFR-P3 is listed as not measured).
4. 30 s windows barely include autovacuum, checkpoints and pool effects, which widens run-to-run ranges.
5. S4 places popular profiles on the lowest IDs, where `ORDER BY id` recommendations already concentrate swipes, so real popularity and the ranking effect are not separated.
6. Login, token refresh and unmatch during traffic are not exercised, and notification streams are open only in S5.

## Side by side

| | Stress suite (S1–S8) | User simulation |
| --- | --- | --- |
| Load model | Closed loop, back to back | Open loop, scheduled per user |
| Traffic | One flow per scenario | All flows at once |
| Actors | Clients picking random users from an ID range | 2,000 users with their own recommendations, seen profiles, chats and tokens |
| Swipe targets | Random IDs (S2, S4); recommended profiles (S6) | Recommended profiles; optional hot-profile share |
| Swipe history | Fixed levels on probe users (S1) | Every user, 0–20,000 |
| Chat | Separate sub-scenarios | Inside sessions, in the user's own matches |
| Notification streams | S5 only | One per user, all run |
| Auth and profile | Not measured | Included |
| Window | 5 s warm-up, 30 s per level | 60 s warm-up, 300 s, 30 s drain |
| Output | Ceiling and latency per scenario | Per-endpoint latency, errors and drops at a target load |
| NFR-P1–P5 | Defines them | Separate view |

## When to use which

- **Optimization PRs:** run the simulation against `bench/baseline-liked-first`, and the stress scenario that matches the change (for example S1 for recommendations, S2/S4 for swipe locking).
- **Final report:** NFR-P1–P5 results come from the stress suite against the Issue #3 baseline; the simulation adds the mixed-traffic view, labeled as modeled traffic.
- **Correctness:** both suites audit invariants; any failure invalidates the run.
