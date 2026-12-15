# Baseline Benchmark Results for Issue #3

We ran the benchmark on Kaggle three times for Phase 1 and three times for the Phase 2 baseline. These measurements establish a reference for evaluating later optimization PRs.

## Benchmark setup

| Item | Value |
| --- | --- |
| Phase 1 application commit | `b7fd0cb593838db99cea2e165a6b9513621dbe6f` |
| Phase 2 baseline application commit | `6703b4fe7c33d319a0eb9154033e9719d3e48974` |
| Notebook commit used in all six runs | `1080aea8722c4a0d8efeedb9fc90ac4e31c73f6d` |
| Environment | Kaggle, 4 vCPUs, 32,098 MiB RAM, Java 21, PostgreSQL 16.16 |
| Workload configuration | `QUICK=False`, 50,000 synthetic users, seed `42`, default measurement window of 30 seconds after a 5-second warm-up |

Each result shows the **median [min-max]** across three runs of the same scenario. The notebook calculates p95 latency for each run before the three values are summarized. [Measurement rules](../analysis/requirements.md#64-measurement-rules)

## Key results

| Scenario and metric | Phase 1 | Phase 2 baseline |
| --- | ---: | ---: |
| S1 · Recommendation reads after 20,000 swipes, p95 (ms) | 52.2 [47.2–60.1] | 49.1 [47.9–56.8] |
| S2 · Uniform swipe traffic with 32 clients, requests/s | 1,408 [1,248–1,630] | 1,346 [1,339–1,638] |
| S4 · Swipes on popular profiles under a Zipf distribution, p95 (ms) | 53.5 [41.8–54.6] | 52.6 [43.3–54.0] |
| S6 · Recommendation reads in mixed sessions with 32 clients, p95 (ms) | 52.1 [44.4–58.5] | 50.9 [47.7–52.7] |
| S7b · Concurrent message sends to the same match, p95 (ms) | 115.5 [103.7–126.2] | 114.0 [98.9–119.5] |
| S7e · Message polling with 1,000 clients, requests/s | 498.9 [498.9–499.1] | 499.0 [498.8–499.4] |

The differences between medians reflect run-to-run variation under these benchmark conditions. Within the Phase 2 baseline, recommendation p95 rose from **5.8 ms** with no prior swipes to **49.1 ms** after 20,000 swipes. This gives later recommendation optimizations a concrete point of comparison.

## Correctness checks

- **S3 · Match creation.** Each trial created all 1,150 expected matches. The checks recorded no missing matches, duplicate matches, or deadlocks.
- **S7d · Unmatching.** The application rejected every message-send request tested after unmatching.
- **Request errors.** Every row in `summary.csv` reported a 0% error rate across all six runs.
- **S5 · SSE notifications.** At 3,000 connections, clients missed 0 to 6 of the 200 expected events during the observation window for each application commit. Each run records this metric separately in `s5_sse.csv`.
