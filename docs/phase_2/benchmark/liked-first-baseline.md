# Liked-first Baseline for Optimization Benchmarks

Branch `bench/baseline-liked-first` (`7452e03`) is the baseline for judging Phase 2 optimizations. It complements the Issue #3 baseline; it does not replace it.

## What it is

| Item | Value |
| --- | --- |
| Base | `6703b4f`, the Issue #3 Phase 2 baseline (same application code as Phase 1, `b7fd0cb`) |
| Added | Liked-first recommendations, cherry-picked from `2efdfe9` |
| Kept from Phase 1 | Swipe row locks (`findByIdForUpdate`), no `pair_likes` |

Recommendations on this branch:

1. Users who liked the caller and whom the caller has not swiped, oldest like first (`findLikers`).
2. The Phase 1 list fills the remaining slots: every unswiped user ordered by ID, skipping users already listed.

## Why

Phase 1 recommends every unswiped user ordered by ID. Every user sees the same low-ID profiles, and a like is no more likely to be returned than any other swipe. This is a single cheap query.

Phase 2 ships liked-first recommendations, which add a second query. Benchmarking an optimization against plain Phase 1 mixes that feature cost into the result, so a real gain can look like no gain or a loss. A baseline with the same features measures only the optimization.

## Rule

The baseline contains every Phase 2 change that is not an optimization. When a new feature changes the work a request does, add it to the baseline branch, or compare against the commit just before the optimization. For example, #15 adds a key insert on every message send; its benchmark compares the commits before and after that change.

## Relation to the Issue #3 baseline

| Baseline | Use |
| --- | --- |
| `6703b4f` ([report](benchmark-baseline-report.md)) | Official reference for the final comparison report against Phase 1, as `requirements.md` requires |
| `bench/baseline-liked-first` | Judging individual optimization PRs |

## Running

`heartlink/benchmark/bench.py` compares `bench/baseline-liked-first` with `vinh/master` by default. Set `HL_REFS` to compare other refs, baseline first:

```bash
HL_REFS=bench/baseline-liked-first,<branch-or-commit> python bench.py
```

On Kaggle, refs that are not the cloned `HL_BRANCH` resolve as `origin/<ref>`, so push every ref you compare. Locally, a local branch takes precedence over `origin/<ref>`; use `origin/<branch>` or a commit to avoid a stale local branch.
