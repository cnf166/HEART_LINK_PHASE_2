# Recommendations (#5, #27, #6)

`GET /api/v1/recommendations?limit=20` returns profiles the caller has not swiped yet. This page describes the current design, what it costs as a user's swipe history grows, and the proposed fix.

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
where s.target_id = :me and s.action = 'LIKE'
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

**`findLikers` grows with the caller's incoming swipes** (QUICK plans only, not yet measured at full size):
- It walks every incoming swipe on `ix_swipes_target` and drops the PASS rows.
- Each like is then checked against the caller's swipes; likers the caller already answered are walked again on every request, oldest first.
- A partial index `swipes (target_id, created_at) WHERE action = 'LIKE'` removes the PASS rows (about half the scan) but not the answered likers. At 500 incoming swipes with 90% answered: 1,048 → 805 blocks.

## Proposed: id cursor (#27, branch `vinh/issue-27`)

- The response adds `next_after`: the last id served from the id-ordered list (likers do not move it).
- The client sends it back: `GET /recommendations?after=<next_after>`.
- `findRecommendations` adds `u.id > :after`, so it starts at the cursor through the primary key instead of walking ids 1…H.
- `findLikers` is unchanged: likers still come first, whatever their id.

Expected: cost close to H = 0 at any history size. QUICK check at H = 500: blocks 20 → 11, rps +13%. **Not yet measured at H = 20,000**; that Kaggle S1 run decides #6.

**Behaviour to know**
- A profile served but not swiped is skipped from that cursor on, until the client restarts from `after=0`.
- With no cursor (new device, reinstall) the request falls back to the scan from id 1: slow once, still correct.
- At the end of the list the page is empty and `next_after` stays; restarting from 0 finds only users not yet swiped.
- Where the cursor lives long-term (client only, or also stored per user on the server) is a decision for #6.

## Reproduce

S1 on Kaggle with `stress_bench.ipynb`: `HL_BRANCH=vinh/issue-27`, `HL_SCENARIOS=S1`, `HL_REFS=vinh/master,vinh/issue-27`, `HL_RUNS=3`. S1 runs the cursor levels only on commits that return `next_after`, and the incoming-likes levels with and without the partial index.
