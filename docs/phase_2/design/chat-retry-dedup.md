# Chat send retries without duplicates (#36)

Resending a chat message must not show it twice (BR-8, FR-13, NFR-C2). This page describes how the server recognizes a resend, why it keeps keys in memory instead of the database, and the measurements behind that choice.

## Problem

A send can succeed on the server while its response is lost (timeout, dropped mobile connection, app killed). The app cannot tell this from a failed send, so it resends. Without a way to recognize the resend, the other person sees the message twice.

Content alone cannot identify a resend: people send "ok" twice on purpose. The app therefore tags each send with its own id.

## Design

**Client**
- Each new message gets `idempotency_key`: a random 32-bit integer.
- Every resend of that message repeats the same key; a new message gets a new key.
- Resend automatically for at most 2 minutes, then show the message as failed.

**Server (`ChatSendKeys`)**
- An in-memory map `(user_id, key) → message id`, entries expire after 2 minutes, purged every minute.
- `ChatService.send` claims the key inside the send's transaction:
  - key free: this send inserts the message and attaches its id to the key;
  - key held by a committed send: return that message (201, same body), no insert;
  - key held by a send still in progress: wait for it to commit, then return its message (409 `IDEMPOTENCY_KEY_IN_PROGRESS` after 30 s);
  - same key with different content or another match: 409 `IDEMPOTENCY_KEY_CONFLICT`.
- A waiting resend sees the message only after commit; a rollback frees the key, so the resend sends normally.
- A send writes one row (`messages`); no key table.

A random 32-bit key is enough because it only has to be unique per user within 2 minutes: at the rate limit (12 messages a minute, so at most 24 keys per window) the chance of two keys colliding is about 1 in 15 million per window.

## Limits

- A resend more than 2 minutes after the first send may create a duplicate.
- An app restart (deploy, crash) clears the keys; a resend across it may create a duplicate.
- Keys are not shared between app instances; heartlink runs one instance.

## Why not a database table (#15)

#15 kept keys in `chat_idempotency_keys` for 24 hours. Each send then ran three writes in one transaction: insert the key, insert the message, update the key with the message id. In S7 (local, only #15 changed) spread sends fell from 3,563 to 1,219 rps (−66%) and PostgreSQL CPU per send rose about 5 times.

The table is removed. `ddl-auto=update` never drops tables, so a database that ran #15 keeps it until dropped by hand:

```sql
DROP TABLE IF EXISTS chat_idempotency_keys;
```

## Evidence

**Resends** (`heartlink/benchmark/retry_check.py`: starts each commit, makes a match through the API, counts rows in `messages`)

| Scenario | Expected | Baseline (`7452e03`, no dedup) | #36 (`40f668b`) |
|---|---|---|---|
| Same send twice | 1 | 2: duplicate | 1 |
| 8 concurrent copies of one send | 1 | 8: duplicate | 1 |
| 2 different sends | 2 | 2 | 2 |

Tests: `Phase1ApiTests` (replay, 409 on reuse, 8 concurrent sends → 1 message, failed send frees the key, send racing unmatch), `ChatDeliverySseIntegrationTests` (a replay sends no second event), `ChatSendKeysTests` (2-minute expiry, rollback, per-user keys).

**Cost** (S7, Kaggle, same session, median of 3 runs)

| Metric | Baseline (`7452e03`) | #36 (`40f668b`) | Change |
|---|---|---|---|
| Spread sends | 1,286 rps, p95 54 ms | 1,112 rps, p95 63 ms | −13.5% rps |
| PostgreSQL CPU per send | 0.61 ms | 0.62 ms | same |
| Hot-match sends | 342 rps, p95 104 ms | 335 rps, p95 108 ms | −2% rps |
| Polling, S7d violations | at target, 0 | at target, 0 | same |

With #15's table, spread sends were 29% of the baseline (473 vs 1,636 rps, Kaggle); with #36 they are 86%. The remaining gap is not in the database (same CPU per send).

**Reproduce**
- Resends: `python retry_check.py bench/baseline-liked-first vinh/issue-36` (local Docker).
- Cost: `stress_bench.ipynb` on Kaggle with `HL_BRANCH=vinh/master`, `HL_REFS=bench/baseline-liked-first,vinh/issue-36`, `HL_SCENARIOS=S7`, `HL_RUNS=3`.
