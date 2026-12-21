# Recommendations (#5, #27, #6)

`GET /api/v1/recommendations?limit=20` returns profiles the caller has not swiped yet. This page describes the current design, what it costs as a user's swipe history and incoming likes grow, and the cursor fix (#27).

## Current design (liked-first)

Two queries in `RecommendationService.list`:
1. **`findLikers`**: users who liked the caller and whom the caller has not answered, oldest like first. They come first because each is a likely match.
2. **`findRecommendations`**: every user the caller has not swiped, by id, filling the remaining slots. A liker already listed is skipped.

```sql
-- findRecommendations
select u.* from users u
where u.id <> :me and not exists (select 1 from swipes s where s.swiper_id = :me and s.target_id = u.id)
order by u.id limit 20

-- findLikers
select u.* from swipes s join users u on u.id = s.swiper_id
where s.target_id = :me and s.action = 'LIKE' and not s.swiped_back
  and not exists (select 1 from swipes m where m.swiper_id = :me and m.target_id = s.swiper_id)
order by s.created_at, s.swiper_id limit 20
```

## Cost

**`findRecommendations` grows with the caller's history.** It walks users from id 1 and checks each one against the caller's swipes, so a caller who has swiped H profiles skips H users before finding 20 new ones.

S1, Kaggle, 8 clients, median of 3 runs (same on the baseline and `vinh/master`):

| History H | rps | p95 | SQL | Blocks read |
|---|---|---|---|---|
| 0 | 2,003 | 6 ms | 0.2 ms | 9 |
| 1,000 | 1,439 | 8 ms | 0.8 ms | 32 |
| 5,000 | 622 | 20 ms | 3.3 ms | 132 |
| 10,000 | 360 | 32 ms | 6.3 ms | 256 |
| 20,000 | 194 | 58 ms | 12.6 ms | 513 |

NFR-P1 at H = 20,000 asks for p95 ≤ 35 ms, SQL ≤ 7.5 ms and ≥ 340 rps: **all three fail.**

**`findLikers` grows with the caller's answered likers.** It walks the caller's incoming likes from the oldest and checks each against the caller's swipes, so likers the caller already answered are walked again on every request.

S1, Kaggle, 8 clients, run 1 (`vinh/issue-27`):

| Incoming likes | Answered | rps | p95 |
|---|---|---|---|
| 5,000 | 0% | 2,370 | 5 ms |
| 1,000 | 50% | 596 | 20 ms |
| 1,000 | 90% | 249 | 46 ms |
| 5,000 | 50% | 40 | 254 ms |
| 5,000 | 90% | 13 | 712 ms |

- A partial index `swipes (target_id, created_at) WHERE action = 'LIKE'` is used but changes throughput by under 3% at most levels: it removes PASS rows, not answered likers. Not adopted.
- EXPLAIN shows 6–11 ms where PostgreSQL spends about 100 ms per request: after a few runs the app's prepared statement switches to a generic plan, made for an average user (about 10 incoming likes, 210 swipes). It loads all the caller's swipes and compares every incoming like against every one of them: 806,875 comparisons and 42 ms at 5,000 likes, 50% answered, against 4 ms with the per-user plan EXPLAIN shows.

## Swiped-back flag (#38)

- `swipes.swiped_back`, on a LIKE: the target has swiped the swiper.
- `SwipeRepository.record` sets it in the swipe's statement: on a new like if the target already swiped, and on the target's like when answering it.
- Partial index `ix_swipes_pending_likes` on `(target_id, created_at) WHERE action = 'LIKE' AND NOT swiped_back`: answered likes leave it, so `findLikers` reads about 20 rows whatever the share answered, and the generic plan only compares those against the caller's swipes.
- A like and its answer committing at the same time can leave the flag false; `findLikers` keeps its `not exists` check, so that costs one extra row, never a wrong result.

Local, same S1 data, 8 clients, `main-phase-2` vs #38:

| Incoming likes, answered | Before | After |
|---|---|---|
| 5,000, 0% | 2,997 rps, p95 3.8 ms | 3,001 rps, p95 3.8 ms |
| 1,000, 50% | 2,005 rps, SQL 1.2 ms | 2,914 rps, SQL 0.19 ms |
| 5,000, 50% | 135 rps, p95 76 ms, SQL 55 ms | 2,043 rps, p95 5.7 ms, SQL 1.3 ms |
| 5,000, 90% | 45 rps, p95 187 ms, SQL 172 ms | 1,396 rps, p95 8.5 ms, SQL 2.3 ms |

A database created before #38 gets the column and index from `ddl-auto=update`, but its old likes stay `false` (correct, just not faster) until backfilled once:

```sql
UPDATE swipes l SET swiped_back = true FROM swipes r
WHERE l.action = 'LIKE' AND r.swiper_id = l.target_id AND r.target_id = l.swiper_id;
```

## Id cursor (#27)

- The response adds `next_after`: the last id served from the id-ordered list (likers do not move it).
- The client sends it back: `GET /recommendations?after=<next_after>`.
- `findRecommendations` adds `u.id > :after`, so it starts at the cursor through the primary key instead of walking ids 1…H.
- `findLikers` is unchanged: likers still come first, whatever their id.

S1, Kaggle, 8 clients, run 1 (`vinh/issue-27`, `after=H` vs no cursor):

| History H | No cursor | Cursor |
|---|---|---|
| 1,000 | 1,397 rps, p95 8.7 ms, SQL 0.73 ms | 1,734 rps, p95 6.9 ms, SQL 0.39 ms |
| 5,000 | 659 rps, p95 18 ms, SQL 3.0 ms | 1,229 rps, p95 10 ms, SQL 1.3 ms |
| 10,000 | 392 rps, p95 30 ms, SQL 5.8 ms | 887 rps, p95 14 ms, SQL 2.2 ms |
| 20,000 | 215 rps, p95 53 ms, SQL 11.6 ms | **576 rps, p95 21 ms, SQL 4.1 ms** |

At H = 20,000 the cursor **meets all three NFR-P1 targets**. Its cost still grows with H, more slowly (9 → 86 blocks from H = 0 to 20,000). Recommended for #6.

**Behaviour to know**
- A profile served but not swiped is skipped from that cursor on, until the client restarts from `after=0`.
- With no cursor (new device, reinstall) the request falls back to the scan from id 1: slow once, still correct.
- At the end of the list the page is empty and `next_after` stays; restarting from 0 finds only users not yet swiped.
- Where the cursor lives long-term (client only, or also stored per user on the server) is a decision for #6.

## Reproduce

S1 on Kaggle with `stress_bench.ipynb`: `HL_BRANCH=vinh/issue-27`, `HL_SCENARIOS=S1`, `HL_REFS=5410f70,vinh/issue-27`, `HL_RUNS=3`. `5410f70` is the commit `vinh/issue-27` branched from. S1 runs the cursor levels only on commits that return `next_after`, and the incoming-likes levels with and without the partial index.
