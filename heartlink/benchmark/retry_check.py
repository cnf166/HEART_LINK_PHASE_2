"""Black-box check of chat send retries: does resending the same message create a duplicate?

Starts each commit with harness.py, makes one match through the API, then counts the messages each scenario leaves.
Run: python retry_check.py <ref> [<ref> ...]
"""
import sys, json, threading, urllib.request, urllib.error
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import harness
from harness import BASE, db, token

HASH = "$2a$10$DuSMEmXqBUBN2MaSDuCix.pqSO30r5FflH..jSf2yTzCgygxHwqva"   # BCrypt("123456")
PG_OPTS = "-c shared_buffers=512MB -c max_connections=200"


def post(path, uid, body):
    req = urllib.request.Request(BASE + path, method="POST", data=json.dumps(body).encode(),
                                 headers={"Content-Type": "application/json", "Authorization": "Bearer " + token(uid)})
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status
    except urllib.error.HTTPError as e:
        return e.code


def count(content):
    return db("select count(*) from messages where content = %s", (content,), fetch=True)[0][0]


def check(ref):
    sha = harness.resolve(ref)
    harness.build([sha])
    harness.start_stack(sha, Path(f"/tmp/retry_check_{sha[:7]}.log"), PG_OPTS, rate_limit=False)
    try:
        db("TRUNCATE users RESTART IDENTITY CASCADE")
        db("INSERT INTO users(email,password_hash,name,bio,created_at) SELECT 'r'||g||'@t', %s, 'R'||g, 'x', now() "
           "FROM generate_series(1,2) g", (HASH,))
        post("/api/v1/swipes", 1, {"target_id": 2, "action": "like"})
        post("/api/v1/swipes", 2, {"target_id": 1, "action": "like"})
        match = db("select id from matches", fetch=True)[0][0]
        path = f"/api/v1/matches/{match}/messages"
        int_keys = harness.int_chat_keys()
        rows = []

        # 1. the response was lost, the app resends the same message with the same key
        key = harness.chat_key(int_keys)
        st = [post(path, 1, {"content": "retry", "idempotency_key": key}) for _ in range(2)]
        rows.append(("Same send twice", "1", count("retry"), st))

        # 2. eight copies of one send arrive at once (retries racing the first attempt)
        key = harness.chat_key(int_keys)
        st = []
        ts = [threading.Thread(target=lambda: st.append(post(path, 1, {"content": "race", "idempotency_key": key})))
              for _ in range(8)]
        for t in ts: t.start()
        for t in ts: t.join()
        rows.append(("8 concurrent copies", "1", count("race"), sorted(st)))

        # 3. two different messages: both must be sent
        st = [post(path, 1, {"content": "distinct", "idempotency_key": harness.chat_key(int_keys)}) for _ in range(2)]
        rows.append(("2 different sends", "2", count("distinct"), st))
        return sha, rows
    finally:
        harness.stop_stack()


if __name__ == "__main__":
    for ref in sys.argv[1:]:
        sha, rows = check(ref)
        print(f"\n{ref} ({sha[:7]})")
        print(f"| Scenario | Expected messages | Messages created | HTTP statuses | Result |")
        print(f"|---|---|---|---|---|")
        for name, want, got, st in rows:
            print(f"| {name} | {want} | {got} | {st} | {'pass' if str(got) == want else 'FAIL: duplicate' if got > int(want) else 'FAIL'} |")
