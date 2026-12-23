# User Simulation Report, 2026-12-20

Phase 2 so far (`vinh/master`, `f40533d`) against the [liked-first baseline](../liked-first-baseline.md) (`7452e03`), using the [user simulation](../benchmark-methods.md#mô-phỏng-người-dùng) in hot-profile mode.

## Summary

- Overall p95 latency fell 35% (50.8 → 33.0 ms) and swipe p95 42% (44.5 → 25.9 ms) at the same throughput.
- Message sends got 10% slower at p50 (7.4 → 8.2 ms), the cost of the #15 idempotency key.
- Every run was valid: 0% errors, 0 dropped requests, 0 correctness violations.

## What changed

| Change | Commit | 
| --- | --- |
| Mutual likes via `pair_likes` instead of user row locks | `968775e` |
| Swipe and pair like recorded in one statement | `f6c3aaa` |
| In-memory rate limiter | `d1d353d` |
| Chat idempotency key (#15) | `ad95537` |

Database admission control (`b1ae0b1`) is also in Phase 2 but disabled by default, so it was off in this run.

## Setup

- Kaggle, 4 vCPU (Xeon 2.20 GHz), 31 GB RAM; Java 21, PostgreSQL 16.16, k6 1.0.0.
- 2,000 active users, 50,000 seeded users.
- `HL_TARGETS=hot`: 20% of swipes go to 20 profiles, Zipf 1.2.
- 60 s warm-up, 300 s measured, 3 runs per commit, alternating.

## Results

Median [min–max] of 3 runs, ms.

| Endpoint | Metric | Baseline | Phase 2 | Change |
| --- | --- | ---: | ---: | ---: |
| All requests | p50 | 6.67 [6.49–6.80] | 5.44 [5.38–6.09] | −18% |
| | p95 | 50.8 [45.5–91.0] | 33.0 [26.6–42.4] | −35% |
| | p99 | 197 [181–435] | 162 [117–197] | −18% |
| `POST /swipes` | p50 | 8.20 [7.92–8.27] | 6.35 [6.27–7.06] | −23% |
| | p95 | 44.5 [39.8–78.6] | 25.9 [21.7–35.2] | −42% |
| hot / cold swipes | p95 | 42.9 / 44.9 | 25.7 / 26.0 | |
| `GET /recommendations` | p95 | 53.7 [48.8–106.5] | 42.4 [32.1–47.5] | −21% |
| `POST /messages` | p50 | 7.40 [7.20–7.46] | 8.17 [8.16–9.28] | +10% |
| | p95 | 44.6 [42.0–76.6] | 33.3 [27.6–39.3] | −25% |
| `GET /matches` | p95 | 111.6 [106.7–146.0] | 98.3 [86.6–109.5] | −12% |

| Other | Baseline | Phase 2 |
| --- | ---: | ---: |
| Throughput (rps) | 792 | 792 |
| App / DB CPU (cores, mean) | 1.28 / 0.95 | 1.19 / 0.88 |
| Connection pool full (s per run) | 12 [8–14] | 12 [5–14] |
| Max lock waits | 1 | 0 |
| Matches created per run | 2,694–2,714 | 2,691–2,737 |

## Findings

- **Lower latency across endpoints.** Swipes gain most, consistent with the `pair_likes` swipe path; the changes are measured together, so the gain cannot be split between them.
- **No hot-profile contention at this load.** Hot swipes are as fast as cold ones on both commits, including the baseline's row locks. Contention needs saturation to appear (stress scenario S4).
- **#15 costs about 0.8 ms per send** at p50.
- **The rate limiter blocked no modeled member** (0% errors). This is a result relative to the model (NFR-R1).

## Limits

- Combined comparison of four changes; per-change effects need their own runs.
- p95 ranges come close (Phase 2 max 42.4 ms, baseline min 45.5 ms); the measurement rule calls for a rerun.
- The 10-connection pool fills for 5–14 s per run, and app, database and k6 share 4 vCPUs; both drive the tail.
- Modeled traffic, not real member behavior (NFR-R5).
