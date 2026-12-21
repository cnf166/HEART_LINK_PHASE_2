# Swipes and mutual likes with `pair_likes` (#8, #25)

A like matches two users when the other side has already liked back. This page describes how a swipe detects that in one statement without locking user rows, and the measurements behind it.

## Problem (Phase 1)

Each swipe locked both users' rows (`SELECT … FOR UPDATE`, ascending id), then inserted the swipe and looked up the reverse like. The locks made two racing likes of one pair see each other, but they also serialized every swipe that touched the same user. A popular profile, liked by many users at once, became a queue (NFR-P2).

## Design

**Table `pair_likes`**: one row per unordered user pair.

| Column | Meaning |
|---|---|
| `user_low_id`, `user_high_id` | the pair, smaller id first (check `user_low_id < user_high_id`); primary key |
| `low_likes` | the lower id has liked the higher one |
| `high_likes` | the higher id has liked the lower one |

The pair is mutual when both flags are true.

**One statement per swipe** (`SwipeRepository.record`), three steps in one round trip:
1. Check that both users exist.
2. Insert the swipe; `ON CONFLICT (swiper_id, target_id) DO NOTHING` turns a repeated swipe into "already swiped" (409).
3. Only for a LIKE that was inserted: upsert the pair row, setting this side's flag, and return `low_likes AND high_likes`.

`SwipeService` then maps the result: 401 / 404 for missing users, 409 for a repeat, and creates the match (with its notification) only when the statement returned `mutual = true`.

**Why exactly one like creates the match**
- Two racing likes of the same pair hit the same `pair_likes` row. PostgreSQL serializes the upsert on that row: the second one waits, then its `DO UPDATE` sees the first one's committed flag.
- So only the second like returns `mutual = true`, and only it creates the match. `uq_match_pair` on `matches` backs this up.
- Swipes on different pairs never wait for each other, even when they share a user: a popular profile is no longer a queue.

**Rule for future code**: anything that deletes swipes (undo, account deletion, test cleanup) must also delete or reset the pair's `pair_likes` row. A stale row with both flags set makes the next like of that pair count as mutual on the first like.

## Evidence

Kaggle, 4 vCPU, same session, median of 3 runs. Baseline `bench/baseline-liked-first` (`7452e03`, Phase 1 row locks) vs `vinh/master` (`5e9eaf7`, `pair_likes`).

**Correctness (S3)**: racing likes, duplicate swipes and "star" pairs, 3 repeats per commit.

| Check | Baseline | `pair_likes` |
|---|---|---|
| Matches created / expected | 1,150 / 1,150 | 1,150 / 1,150 |
| Violations (missing, duplicate, orphan matches, deadlocks, 5xx) | 0 | 0 |

**Write throughput (S2, uniform targets)**

| Clients | Baseline | `pair_likes` |
|---|---|---|
| 16 | 1,639 rps | 1,999 rps (+22%) |
| 32 | 1,664 rps | 2,014 rps (+21%) |
| 64 | 1,611 rps, p95 75 ms | 1,968 rps, p95 55 ms |

**Popular profiles (S4, Zipf 1.2, 32 clients, top 10 profiles get 50% of likes)**

| Metric | Baseline | `pair_likes` | NFR-P2 target |
|---|---|---|---|
| Total rps | 1,447 | 1,846 | ≥ 1,235 |
| Popular-profile p95 | 40 ms | 22 ms | ≤ 45 ms |
| Popular vs other p95 | 40.4 vs 35.6 ms | 22.4 vs 22.5 ms | |
| Loss vs uniform | −7.9% | −3.6% | ≤ 5% |
| Lock waiters (mean) | 1.25 | 0 | |

Hot profiles now cost the same as cold ones: likes of one popular profile from different users are different pairs, so they never share a row or wait for each other (#26).
