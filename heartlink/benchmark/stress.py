# Heartlink scenario stress suite (local or Kaggle)
#
# Runs scenarios S1–S8 on each commit in `HL_REFS` (baseline first), commits alternating. Ported from the stress notebook
# `heartlink_kaggle_bench.ipynb` at d1d353d: scenarios, levels, seed and the closed-loop aiohttp driver are unchanged, so
# results compare with the Issue #3 baseline report (made with its S1–S7 at 1080aea).
#
# - Settings: `HL_REFS`, `HL_RUNS` (default 3), `HL_SCENARIOS` (default S1,S2,S3,S4,S5,S6,S7,S8). `HL_QUICK=1` = pipeline check only.
#   Scenarios run in that order on the same seed; a subset can differ slightly from a full run, since earlier scenarios add rows.
# - S1–S7 run with the rate limiter off (they measure capacity); S8 restarts the app with it off, then on.
# - Local: `python stress.py` (Docker for the stack; this process generates the load, on CPUs 4-11). Kaggle: stress_bench.ipynb
#   clones `HL_BRANCH` and runs this file; commits must be pushed.
# - Results: one zip per run, `results/<time>-<ref>-<label>.zip`, and one report per execution, `results/report-<time>-<label>.md`,
#   rewritten after every run.

import os, sys, json, time, random, shutil, threading, asyncio, urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))   # runpy (stress_bench.ipynb) does not put this folder on the path
import harness
from harness import ON_KAGGLE, RESULTS_ROOT, BASE, HOST, db, md_table

QUICK = bool(int(os.environ.get("HL_QUICK", "0")))   # True = pipeline check only, do NOT report these numbers
REFS = os.environ.get("HL_REFS", "bench/baseline-liked-first,vinh/master").split(",")   # baseline first, then candidate(s)
RUNS = int(os.environ.get("HL_RUNS", "1" if QUICK else "3"))       # runs per commit
ALL_SCENARIOS = ["S1", "S2", "S3", "S4", "S5", "S6", "S7", "S8"]
SCENARIOS = [s for s in ALL_SCENARIOS if s in os.environ.get("HL_SCENARIOS", ",".join(ALL_SCENARIOS)).split(",")]
assert SCENARIOS, "HL_SCENARIOS must name at least one of " + ",".join(ALL_SCENARIOS)
BRANCH = os.environ.get("HL_BRANCH", "vinh/master")   # Kaggle: branch stress_bench.ipynb clones to get this file

CFG = dict(
    REFS=REFS, RUNS=RUNS, SCENARIOS=SCENARIOS, ON_KAGGLE=ON_KAGGLE, BRANCH=BRANCH,
    PG_PORT=harness.PG_PORT, APP_PORT=harness.APP_PORT, JVM_OPTS=harness.JVM_OPTS,
    PG_OPTS="-c shared_buffers=512MB -c max_connections=200",   # the notebook's settings (bench.py adds max_wal_size)
    N_USERS=50_000,
    DURATION=30, WARMUP=5,                                      # seconds per load level (warm-up excluded from results)
    S1_LEVELS=[0, 100, 1000, 5000, 10000, 20000], S1_PROBES=16, S1_CONC=8,
    S1_INCOMING=[100, 1000, 5000], S1_ANSWERED=[0, 50, 90],
    S2_CONC=[1, 4, 16, 32, 64],
    S3_PAIRS=1000, S3_DUP=300, S3_STAR=150, S3_REPEATS=3,
    S4_CONC=32, S4_ZIPF=1.2, S4_HOT_K=10,
    S5_CONNS=[100, 1000, 3000], S5_PAIRS=100, S5_RATE=20,
    S6_CONC=[8, 32, 64],
    S7_MATCHES=1000, S7_CONC=32, S7_HIST=[0, 1000, 10000], S7_POLLERS=[200, 1000], S7_POLL_S=2.0, S7_CANCEL=100,
    SEED=42,
)
if QUICK:
    CFG.update(N_USERS=3000, DURATION=4, WARMUP=1, S1_LEVELS=[0, 100, 500], S1_PROBES=4, S1_CONC=4,
               S1_INCOMING=[100, 500], S1_ANSWERED=[0, 90],
               S2_CONC=[1, 8], S3_PAIRS=60, S3_DUP=20, S3_STAR=30, S3_REPEATS=1,
               S4_CONC=8, S5_CONNS=[20, 100], S5_PAIRS=10, S5_RATE=10, S6_CONC=[4],
               S7_MATCHES=60, S7_CONC=8, S7_HIST=[0, 500], S7_POLLERS=[20, 60], S7_POLL_S=1.0, S7_CANCEL=20)

print("ON_KAGGLE =", ON_KAGGLE, "| QUICK =", QUICK, "| REFS =", REFS, "| RUNS =", RUNS, "| SCENARIOS =", SCENARIOS,
      "| RESULTS =", RESULTS_ROOT)

# ## 0. Host, tools and build (harness.py)

harness.setup("pip install -q aiohttp psycopg2-binary pyjwt psutil pandas numpy")
if not ON_KAGGLE:
    # this process is the load generator: keep it off the stack's CPUs 0-3, like bench.py's k6 container
    cpus = {c for c in range(4, 12) if c < os.cpu_count()}
    if cpus: os.sched_setaffinity(0, cpus)
SHAS = {ref: harness.resolve(ref) for ref in REFS}
SCRIPT_COMMIT = harness.git("rev-parse", "HEAD")   # commit of this file (locally the working tree may differ)
print(SHAS, "| stress.py from", "branch " + BRANCH if ON_KAGGLE else "working tree", SCRIPT_COMMIT[:12])
harness.build(SHAS.values())

# ## 1. Load generator, statistics and resource monitor
# - Closed loop (aiohttp): N virtual users send requests back to back for DURATION s; the first WARMUP s are dropped.
# - Tokens are self-signed with the app's JWT_SECRET, so BCrypt (CPU-bound) does not distort other endpoints; the smoke test
#   checks real login once.
# - Every second: CPU cores and RSS of the app, PostgreSQL and this process (the load generator), PostgreSQL lock waiters.
#   App, database and load generator share the machine's CPUs on Kaggle; `client_cores` shows the generator's share.

import aiohttp, psutil, psycopg2
import numpy as np, pandas as pd

_tok = {}   # cleared every run
def token(uid):
    t = _tok.get(uid)
    if t is None:
        t = _tok[uid] = harness.token(uid)
    return t

def arun(coro):
    # runs the coroutine in its own thread, so it works with or without a running event loop (Jupyter)
    box = {}
    def target():
        try: box["v"] = asyncio.run(coro)
        except BaseException as e: box["e"] = e
    th = threading.Thread(target=target); th.start(); th.join()
    if "e" in box: raise box["e"]
    return box["v"]

async def call(sess, rec, name, method, path, uid, body=None, ok=(200,), tag=""):
    t0 = time.perf_counter()
    st, data = -1, b""
    try:
        async with sess.request(method, BASE + path, json=body,
                                headers={"Authorization": "Bearer " + token(uid)}) as r:
            data = await r.read(); st = r.status
    except Exception:
        pass
    t1 = time.perf_counter()
    rec.append((t0, name, tag, (t1 - t0) * 1000.0, st, st in ok))
    return st, data

COLS = ["t0", "name", "tag", "lat_ms", "status", "ok"]

async def closed_loop(n_vu, duration, warmup, worker):
    rec = []
    t_start = time.perf_counter(); stop = t_start + warmup + duration
    conn = aiohttp.TCPConnector(limit=0)
    async with aiohttp.ClientSession(connector=conn, timeout=aiohttp.ClientTimeout(total=60)) as sess:
        async def vu(i):
            rng = random.Random(CFG["SEED"] * 1000 + i + int(time.time()) % 997)
            while time.perf_counter() < stop:
                await worker(sess, rec, rng, i)
        await asyncio.gather(*[vu(i) for i in range(n_vu)])
    df = pd.DataFrame(rec, columns=COLS)
    df["t"] = df.t0 - t_start
    return df[df.t >= warmup].copy()

LOCK_SQL = '''select count(*) filter (where wait_event_type='Lock'), count(*) filter (where state='active')
              from pg_stat_activity where datname='heartlink' and pid<>pg_backend_pid()'''

class Monitor(threading.Thread):
    def __init__(self, interval=1.0):
        super().__init__(daemon=True)
        self.app, self.pg, self.me = psutil.Process(APP_PID), psutil.Process(PG_PID), psutil.Process(os.getpid())
        self.interval, self.ev, self.samples = interval, threading.Event(), []
    @staticmethod
    def _use(procs):
        cpu = rss = 0
        for p in procs:
            try:
                t = p.cpu_times(); cpu += t.user + t.system; rss += p.memory_info().rss
            except psutil.Error: pass
        return cpu, rss
    def run(self):
        conn = psycopg2.connect(harness.dsn()); conn.autocommit = True; cur = conn.cursor()
        prev = None
        while not self.ev.is_set():
            now = time.perf_counter()
            try: pgp = [self.pg] + self.pg.children(recursive=True)
            except psutil.Error: pgp = [self.pg]
            a, b, c = self._use([self.app]), self._use(pgp), self._use([self.me])
            try:
                cur.execute(LOCK_SQL); lw, act = cur.fetchone()
            except Exception: lw = act = 0
            if prev:
                dt = max(now - prev[0], 1e-6)
                try: thr = self.app.num_threads()
                except psutil.Error: thr = 0
                self.samples.append(dict(
                    java_cores=max(0, (a[0] - prev[1]) / dt), pg_cores=max(0, (b[0] - prev[2]) / dt),
                    client_cores=max(0, (c[0] - prev[3]) / dt),
                    java_rss_mb=a[1] / 2**20, pg_rss_mb=b[1] / 2**20,
                    lock_waiters=lw, pg_active=act, java_threads=thr))
            prev = (now, a[0], b[0], c[0])
            self.ev.wait(self.interval)
        conn.close()
    def stop(self):
        self.ev.set(); self.join(timeout=5)
    def summary(self, skip=0):
        s = pd.DataFrame(self.samples[skip:]) if len(self.samples) > skip else pd.DataFrame(self.samples)
        if s.empty: return {}
        return dict(java_cores=s.java_cores.mean(), pg_cores=s.pg_cores.mean(), client_cores=s.client_cores.mean(),
                    java_rss_mb=s.java_rss_mb.max(), pg_rss_mb=s.pg_rss_mb.max(), java_threads=s.java_threads.max(),
                    lock_waiters_mean=s.lock_waiters.mean(), lock_waiters_max=s.lock_waiters.max(),
                    pg_active_mean=s.pg_active.mean())

def pct(x, q): return float(np.percentile(x, q)) if len(x) else float("nan")

def summarize(df, scenario, level, mon, extra=None, by_tag=True):
    # one row per (scenario, level, endpoint, tag), appended to ROWS
    out = []
    groups = df.groupby(["name", "tag"]) if by_tag else df.groupby("name")
    for k, g in groups:
        name, tag = k if by_tag else (k, "all")
        row = dict(scenario=scenario, level=level, name=name, tag=tag, count=len(g),
                   rps=len(g) / CFG["DURATION"], err_pct=100.0 * (1 - g.ok.mean()),
                   mean_ms=g.lat_ms.mean(), p50_ms=pct(g.lat_ms, 50), p95_ms=pct(g.lat_ms, 95),
                   p99_ms=pct(g.lat_ms, 99), max_ms=g.lat_ms.max())
        row.update(mon); row.update(extra or {})
        out.append(row)
    ROWS.extend(out)
    return pd.DataFrame(out)

def run_step(scenario, level, n_vu, worker, extra=None, show=True, by_tag=True):
    mon = Monitor(); mon.start()
    try:
        df = arun(closed_loop(n_vu, CFG["DURATION"], CFG["WARMUP"], worker))
    finally:
        mon.stop()
    df.to_csv(WORK / f"raw_{scenario}_{level}.csv.gz", index=False)
    res = summarize(df, scenario, level, mon.summary(skip=CFG["WARMUP"]), extra, by_tag)
    if show:
        cols = ["name", "tag", "count", "rps", "err_pct", "p50_ms", "p95_ms", "p99_ms", "java_cores", "pg_cores", "client_cores", "lock_waiters_mean"]
        print(f"[{scenario} | level={level}]"); print(res[cols].round(2).to_string(index=False))
    return df, res

def show(df, cols):
    print(df[cols].round(2).to_string(index=False))

HASH = "$2a$10$DuSMEmXqBUBN2MaSDuCix.pqSO30r5FflH..jSf2yTzCgygxHwqva"   # BCrypt("123456") from seed/seed.sql

def smoke():
    # real login and one authenticated request, then a request with a self-signed token
    db("TRUNCATE users RESTART IDENTITY CASCADE")
    db("INSERT INTO users(email,password_hash,name,bio,created_at) VALUES ('smoke@bench.test',%s,'Smoke','x',now())", (HASH,))
    import urllib.request as ur
    req = ur.Request(BASE + "/api/v1/auth/login", data=json.dumps({"email": "smoke@bench.test", "password": "123456"}).encode(),
                     headers={"Content-Type": "application/json"})
    t0 = time.perf_counter(); tk = json.loads(ur.urlopen(req).read())["access_token"]; login_ms = (time.perf_counter() - t0) * 1000
    req = ur.Request(BASE + "/api/v1/recommendations?limit=5", headers={"Authorization": "Bearer " + tk})
    assert ur.urlopen(req).status == 200
    req = ur.Request(BASE + "/api/v1/recommendations?limit=5", headers={"Authorization": "Bearer " + token(1)})
    assert ur.urlopen(req).status == 200
    global INT_KEYS
    INT_KEYS = harness.int_chat_keys()
    print(f"OK: real login {login_ms:.0f} ms (BCrypt, first call), self-signed JWT accepted. Chat keys:", "int" if INT_KEYS else "uuid")

# ## 2. Seed data
# Id layout (N_USERS = 50,000):
#
# | Ids        | Used for                                                         |
# |------------|------------------------------------------------------------------|
# | 1 … 40%    | swipe targets / recommended profiles (hot profiles = lowest ids) |
# | 40% … 60%  | swipers for S2/S4 (first half) and S6 (second half)              |
# | 60% … 80%  | S3 (match correctness)                                           |
# | 80% … 90%  | S1 probe users with a fixed swipe history                        |
# | 90% … 100% | S5 (SSE connections), then S7 chats and S8 accounts              |
#
# An S1 probe at level H has passed on ids 1…H: recommendations are served in id order, so after H swipes a user has
# swiped exactly 1…H. This is the realistic and the worst case.

def seed():
    global L, T_MAX, S1_LEVELS, S1_PROBES, S1_LIKES, SWIPED_BACK
    N = CFG["N_USERS"]
    def rng_ids(a, b): return (int(a * N) + 1, int(b * N))
    L = dict(targets=rng_ids(0.0, 0.4), pool=rng_ids(0.4, 0.6), s3=rng_ids(0.6, 0.8), s1=rng_ids(0.8, 0.9), s5=rng_ids(0.9, 1.0))
    pool_mid = (L["pool"][0] + L["pool"][1]) // 2
    L["pool_a"] = (L["pool"][0], pool_mid)          # S2, S4
    L["pool_b"] = (pool_mid + 1, L["pool"][1])      # S6
    T_MAX = L["targets"][1]
    print(L)

    db("TRUNCATE users RESTART IDENTITY CASCADE")
    db('''INSERT INTO users(email,password_hash,name,bio,created_at)
          SELECT 'u'||g||'@bench.test', %s, 'User '||g, 'bio '||g, now() FROM generate_series(1,%s) g''', (HASH, N))

    S1_LEVELS = [h for h in CFG["S1_LEVELS"] if h <= T_MAX]
    S1_PROBES = {}
    base = L["s1"][0]
    for i, H in enumerate(S1_LEVELS):
        ids = list(range(base + i * CFG["S1_PROBES"], base + (i + 1) * CFG["S1_PROBES"]))
        assert ids[-1] <= L["s1"][1], "S1 id range too small"
        S1_PROBES[H] = ids
        if H > 0:
            db('''INSERT INTO swipes(swiper_id,target_id,action,created_at)
                  SELECT p, t, 'PASS', now() FROM unnest(%s::bigint[]) p CROSS JOIN generate_series(1,%s) t''', (ids, H))
    # incoming-likes probes: users 1…I swiped the probe, even ids LIKE and odd PASS, oldest first by id; the probe has
    # passed on its oldest A% of likers, which findLikers must skip before it reaches an unanswered one
    S1_LIKES = {}
    base += len(S1_LEVELS) * CFG["S1_PROBES"]
    for I in [i for i in CFG["S1_INCOMING"] if i <= T_MAX]:
        for A in CFG["S1_ANSWERED"]:
            ids = list(range(base, base + CFG["S1_PROBES"])); base += CFG["S1_PROBES"]
            assert ids[-1] <= L["s1"][1], "S1 id range too small"
            S1_LIKES[(I, A)] = ids
    # one insert in random order, so each probe's incoming swipes are spread over the heap as with real traffic
    # instead of packed on a few pages, which would make filtering out PASS rows nearly free
    probes = [p for ids in S1_LIKES.values() for p in ids]
    counts = [I for (I, _), ids in S1_LIKES.items() for _ in ids]
    if probes:
        db('''SELECT setseed(0.42);
              INSERT INTO swipes(swiper_id,target_id,action,created_at)
              SELECT t, x.p, CASE WHEN t %% 2 = 0 THEN 'LIKE' ELSE 'PASS' END, now() - make_interval(secs => x.i - t)
              FROM unnest(%s::bigint[], %s::int[]) AS x(p, i) CROSS JOIN LATERAL generate_series(1, x.i) t
              ORDER BY random()''', (probes, counts))
    for (I, A), ids in S1_LIKES.items():
        answered = I // 2 * A // 100
        if answered:
            db('''INSERT INTO swipes(swiper_id,target_id,action,created_at)
                  SELECT p, 2 * k, 'PASS', now() FROM unnest(%s::bigint[]) p CROSS JOIN generate_series(1,%s) k''', (ids, answered))
    # commits with swipes.swiped_back (#38) set it on every swipe; these raw inserts bypass the app, so set it here
    SWIPED_BACK = db("select count(*) from information_schema.columns where table_name = 'swipes' and column_name = 'swiped_back'", fetch=True)[0][0] > 0
    if SWIPED_BACK:
        db('''UPDATE swipes l SET swiped_back = true FROM swipes r
              WHERE l.action = 'LIKE' AND r.swiper_id = l.target_id AND r.target_id = l.swiper_id''')
    db("ANALYZE")
    print("users, swipes:", db("select (select count(*) from users), (select count(*) from swipes)", fetch=True)[0])

    # warm up the JVM, JIT and pool before measuring (S5 users; their swipes are deleted again)
    async def warm_worker(sess, rec, rng, i):
        lo5, hi5 = L["s5"]; uid = rng.randint(lo5, min(lo5 + 199, hi5))
        await call(sess, rec, "warm", "GET", "/api/v1/recommendations?limit=20", uid)
        await call(sess, rec, "warm", "POST", "/api/v1/swipes", uid, {"target_id": rng.randint(1, T_MAX), "action": "pass"}, ok=(201, 409))
    _w = arun(closed_loop(16, 3 if QUICK else 20, 0, warm_worker))
    print(f"Warm-up done: {len(_w)} requests, not counted.")
    db("DELETE FROM swipes WHERE swiper_id BETWEEN %s AND %s", L["s5"])

# ## S1 – recommendation cost by swipe history and incoming likes
# - History: 16 probe users per level H, each has passed on ids 1…H; measured from the start and with the cursor
#   `after=H` a client would hold after paging that far (#27), which servers without it ignore.
# - Incoming likes: 16 probe users per level (I, A), each swiped by I users (half LIKE) and having passed on A% of its likers.
# Measures `GET /recommendations?limit=20` at 8 clients, plus `EXPLAIN (ANALYZE, BUFFERS)` of the SQL behind
# `findRecommendations` (`db_*`) and `findLikers` (`likers_*`): execution time and blocks read; plans go to `plan_S1_*.json`.
# If p95 and the SQL time grow about linearly with H or I, recommendation cost depends on it.
# The incoming levels run again with the partial index `ix_swipes_target_like` for findLikers (#27), dropped afterwards
# so later scenarios keep the app's schema.

RECO_SQL = '''EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)
select u.* from users u
where u.id > %s and u.id <> %s and not exists (select 1 from swipes s where s.swiper_id = %s and s.target_id = u.id)
order by u.id limit 20'''

# findLikers (Phase 2); on commits without it this still measures the query on the same data. {pending} is the
# swiped_back filter on commits that have it (#38). EXPLAIN plans with the literal ids, while the app's prepared
# statement may switch to a generic plan; compare with the measured latency.
LIKERS_SQL = '''EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)
select u.* from swipes s join users u on u.id = s.swiper_id
where s.target_id = %s and s.action = 'LIKE'{pending}
  and not exists (select 1 from swipes m where m.swiper_id = %s and m.target_id = s.swiper_id)
order by s.created_at, s.swiper_id limit 20'''

def explain_probe(sql, params, plan_file, reps=5):
    # median execution time and blocks (hit + read) over reps; the first plan is saved
    ex, hits = [], []
    for k in range(reps):
        x = db(sql, params, fetch=True)[0][0]
        x = json.loads(x) if isinstance(x, str) else x
        if k == 0: (WORK / plan_file).write_text(json.dumps(x, indent=1))
        ex.append(x[0]["Execution Time"])
        p = x[0]["Plan"]; hits.append(p.get("Shared Hit Blocks", 0) + p.get("Shared Read Blocks", 0))
    return float(np.median(ex)), int(np.median(hits))

def s1_level(scenario, level, probes, tag, extra, after=0):
    async def w(sess, rec, rng, i):
        await call(sess, rec, "GET /recommendations", "GET", f"/api/v1/recommendations?limit=20&after={after}", rng.choice(probes), tag=tag)
    db_ms, db_blocks = explain_probe(RECO_SQL, (after, probes[0], probes[0]), f"plan_S1_{level}_reco.json")
    likers_ms, likers_blocks = explain_probe(LIKERS_SQL.format(pending=" and not s.swiped_back" if SWIPED_BACK else ""), (probes[0], probes[0]), f"plan_S1_{level}_likers.json")
    _, res = run_step(scenario, level, CFG["S1_CONC"], w, extra=dict(
        extra, db_exec_ms=db_ms, db_blocks=db_blocks, likers_exec_ms=likers_ms, likers_blocks=likers_blocks))
    return res

def s1():
    cols = ["rps", "p50_ms", "p95_ms", "p99_ms", "db_exec_ms", "db_blocks", "likers_exec_ms", "likers_blocks", "pg_cores", "java_cores"]
    # cursor levels only where the app returns next_after; elsewhere the EXPLAIN would show a query the app never runs
    uid = S1_PROBES[S1_LEVELS[0]][0]
    req = urllib.request.Request(BASE + "/api/v1/recommendations?limit=1", headers={"Authorization": "Bearer " + token(uid)})
    has_cursor = "next_after" in json.loads(urllib.request.urlopen(req, timeout=10).read())
    print("cursor (next_after):", has_cursor)
    res = [s1_level("S1_reco_vs_history", f"{H}{'_cursor' if c else ''}", S1_PROBES[H], f"H={H}{' cursor' if c else ''}",
                    dict(history=H, cursor=c), after=H if c else 0)
           for H in S1_LEVELS for c in ((False, True) if has_cursor else (False,))]
    show(pd.concat(res), ["history", "cursor"] + cols)
    if not S1_LIKES: return
    def incoming(idx):
        return [s1_level("S1_reco_vs_incoming", f"I{I}_A{A}_idx{idx}", ids, f"I={I} A={A}% idx={idx}",
                         dict(incoming=I, answered_pct=A, likes_index=idx))
                for (I, A), ids in S1_LIKES.items()]
    res = incoming("off")
    db("CREATE INDEX ix_swipes_target_like ON swipes (target_id, created_at) WHERE action = 'LIKE'")
    db("ANALYZE swipes")
    try:
        res += incoming("on")
        # shows whether the app's own findLikers used the index, not only the EXPLAIN copy
        print("ix_swipes_target_like scans:", db("select idx_scan from pg_stat_user_indexes where indexrelname = 'ix_swipes_target_like'", fetch=True)[0][0])
    finally:
        db("DROP INDEX ix_swipes_target_like")
    show(pd.concat(res), ["incoming", "answered_pct", "likes_index"] + cols)

# ## S2 – write load: `POST /swipes` by concurrency
# Each request picks a swiper in `pool_a` and a uniformly random target (no pair twice, to avoid 409), at rising client
# counts to find saturation. The app keeps Spring Boot's defaults (HikariCP 10 connections, Tomcat 200 threads).

def uniform_sampler(rng): return rng.randint(1, T_MAX)

def make_swipe_worker(pool, sampler, like_p=0.5):
    async def w(sess, rec, rng, i):
        uid = tgt = None
        for _ in range(30):
            uid = rng.randint(*pool); tgt = sampler(rng)
            if (uid, tgt) not in USED:
                USED.add((uid, tgt)); break
        act = "like" if rng.random() < like_p else "pass"
        await call(sess, rec, "POST /swipes", "POST", "/api/v1/swipes", uid, {"target_id": tgt, "action": act},
                   ok=(201, 409), tag="hot" if tgt <= CFG["S4_HOT_K"] else "cold")
    return w

def s2():
    res_all = []
    for c in CFG["S2_CONC"]:
        _, res = run_step("S2_swipe_uniform", c, c, make_swipe_worker(L["pool_a"], uniform_sampler), extra=dict(concurrency=c), show=False, by_tag=False)
        res_all.append(res)
    show(pd.concat(res_all), ["concurrency", "count", "rps", "err_pct", "p50_ms", "p95_ms", "p99_ms", "java_cores", "pg_cores", "client_cores", "lock_waiters_mean"])

# ## S3 – match correctness under contention
# Three concurrent tests, repeated S3_REPEATS times (races are probabilistic):
# 1. Reciprocal pairs: A and B like each other at once. Expect exactly 1 match and exactly 1 response with `matched=true`.
# 2. Duplicate swipe: the same A→B twice at once. Expect one 201 and one 409.
# 3. Star: one hub and many users like each other at once (contention on one row). Expect no deadlock, 1 match per pair.
# Then database invariants are checked. Every violation count must be 0.

S3_CHECKS = {
 "missing_match": '''SELECT count(*) FROM swipes s1 JOIN swipes s2 ON s1.swiper_id=s2.target_id AND s1.target_id=s2.swiper_id
    WHERE s1.action='LIKE' AND s2.action='LIKE' AND s1.swiper_id<s1.target_id AND s1.swiper_id BETWEEN %(lo)s AND %(hi)s
    AND NOT EXISTS (SELECT 1 FROM matches m WHERE m.user_a_id=s1.swiper_id AND m.user_b_id=s1.target_id)''',
 "orphan_match": '''SELECT count(*) FROM matches m WHERE m.user_a_id BETWEEN %(lo)s AND %(hi)s AND NOT EXISTS (
    SELECT 1 FROM swipes s1 JOIN swipes s2 ON s1.swiper_id=s2.target_id AND s1.target_id=s2.swiper_id
    WHERE s1.swiper_id=m.user_a_id AND s1.target_id=m.user_b_id AND s1.action='LIKE' AND s2.action='LIKE')''',
 "duplicate_pair": '''SELECT count(*) FROM (SELECT 1 FROM matches WHERE user_a_id BETWEEN %(lo)s AND %(hi)s
    GROUP BY least(user_a_id,user_b_id), greatest(user_a_id,user_b_id) HAVING count(*)>1) t''',
 "non_canonical_pair": "SELECT count(*) FROM matches WHERE user_a_id BETWEEN %(lo)s AND %(hi)s AND user_a_id>=user_b_id",
 "notification_mismatch": '''SELECT count(*) FROM matches m WHERE m.user_a_id BETWEEN %(lo)s AND %(hi)s
    AND (SELECT count(*) FROM notifications n WHERE n.match_id=m.id) <> 2''',
}

def clean_range(lo, hi):
    db("DELETE FROM notifications WHERE user_id BETWEEN %s AND %s", (lo, hi))
    db("DELETE FROM matches WHERE user_a_id BETWEEN %s AND %s", (lo, hi))
    db("DELETE FROM swipes WHERE swiper_id BETWEEN %s AND %s", (lo, hi))
    # since pair_likes (Phase 2), a stale row would make the next like of a reused pair count as mutual
    if db("select to_regclass('public.pair_likes') is not null", fetch=True)[0][0]:
        db("DELETE FROM pair_likes WHERE user_low_id BETWEEN %s AND %s OR user_high_id BETWEEN %s AND %s", (lo, hi, lo, hi))

def deadlocks():
    return db("select deadlocks from pg_stat_database where datname='heartlink'", fetch=True)[0][0]

async def s3_once():
    lo, hi = L["s3"]; ids = iter(range(lo, hi + 1))
    P, D, S = CFG["S3_PAIRS"], CFG["S3_DUP"], CFG["S3_STAR"]
    pairs = [(next(ids), next(ids)) for _ in range(P)]
    dups  = [(next(ids), next(ids)) for _ in range(D)]
    hub   = next(ids); spokes = [next(ids) for _ in range(S)]
    rec = []
    async with aiohttp.ClientSession(connector=aiohttp.TCPConnector(limit=0), timeout=aiohttp.ClientTimeout(total=120)) as sess:
        async def sw(a, b):
            st, data = await call(sess, rec, "POST /swipes", "POST", "/api/v1/swipes", a, {"target_id": b, "action": "like"}, ok=(201, 409), tag="s3")
            try: matched = bool(json.loads(data).get("matched"))
            except Exception: matched = False
            return st, matched
        r_pairs = await asyncio.gather(*[asyncio.gather(sw(a, b), sw(b, a)) for a, b in pairs],
                                       *[asyncio.gather(sw(a, b), sw(a, b)) for a, b in dups],
                                       asyncio.gather(*([sw(s, hub) for s in spokes] + [sw(hub, s) for s in spokes])))
    rp, rd, rs = r_pairs[:P], r_pairs[P:P + D], r_pairs[-1]
    v = {}
    v["pair_bad_status"]   = sum(1 for r in rp if any(st != 201 for st, _ in r))
    v["pair_matched_flag"] = sum(1 for r in rp if sum(m for _, m in r) != 1)       # expect exactly 1 response with matched=true
    v["dup_not_201_409"]   = sum(1 for r in rd if sorted(st for st, _ in r) != [201, 409])
    v["star_bad_status"]   = sum(1 for st, _ in rs if st != 201)
    v["star_matched_flag"] = abs(sum(m for _, m in rs) - S)                        # expect exactly S responses with matched=true
    df = pd.DataFrame(rec, columns=COLS)
    return v, df

S3_INFO = ("matches_created", "expected_matches", "p95_ms")   # S3 columns that are not violations

def s3():
    rows = []
    lo, hi = L["s3"]
    for rep in range(CFG["S3_REPEATS"]):
        clean_range(lo, hi)
        d0 = deadlocks()
        v, df = arun(s3_once())
        v["deadlocks"] = deadlocks() - d0
        v["http_5xx_or_exc"] = int((~df.status.between(200, 499)).sum())
        for k, q in S3_CHECKS.items():
            v["db_" + k] = db(q, {"lo": lo, "hi": hi}, fetch=True)[0][0]
        v["matches_created"] = db("select count(*) from matches where user_a_id between %s and %s", (lo, hi), fetch=True)[0][0]
        v["expected_matches"] = CFG["S3_PAIRS"] + CFG["S3_STAR"]
        v["p95_ms"] = pct(df.lat_ms, 95); v["rep"] = rep + 1
        rows.append(v)
    S3 = pd.DataFrame(rows).set_index("rep")
    S3.to_csv(WORK / "s3_correctness.csv")
    OUT["S3"] = S3
    print("S3 violations (expected 0):", int(S3.drop(columns=list(S3_INFO)).sum().sum()))
    print(S3.T.to_string())

# ## S4 – popular profiles (Zipf)
# Swipe targets follow Zipf (lowest id = most popular) at the same concurrency as an S2-style uniform baseline. Compare
# `hot` vs `cold` latency and `lock_waiters_*` (PostgreSQL backends waiting on a lock).

def s4():
    ranks = np.arange(1, T_MAX + 1, dtype=float)
    w_ = ranks ** (-CFG["S4_ZIPF"]); cdf = np.cumsum(w_ / w_.sum())
    def zipf_sampler(rng): return int(min(np.searchsorted(cdf, rng.random()) + 1, T_MAX))
    c, hot_k = CFG["S4_CONC"], CFG["S4_HOT_K"]
    print(f"Share of requests to the top {hot_k} profiles under Zipf(s={CFG['S4_ZIPF']}): {cdf[hot_k-1]*100:.1f}%")
    _, S4u = run_step("S4_baseline_uniform", c, c, make_swipe_worker(L["pool_a"], uniform_sampler), extra=dict(concurrency=c), show=False)
    _, S4z = run_step("S4_zipf", c, c, make_swipe_worker(L["pool_a"], zipf_sampler), extra=dict(concurrency=c), show=False)
    show(pd.concat([S4u.assign(workload="uniform"), S4z.assign(workload="zipf")]),
         ["workload", "tag", "count", "rps", "p50_ms", "p95_ms", "p99_ms", "err_pct", "lock_waiters_mean", "lock_waiters_max", "pg_cores"])

# ## S5 – match notification delay over SSE
# Opens C `GET /notifications/stream` connections (one user each), then pairs like each other at S5_RATE pairs/s. Measures
# the time from the second like (which creates the match) to each side receiving `match.created`, lost events, and app
# memory and threads by connection count. Polling every T s would give a mean delay of about T/2 (at most T).

async def s5_level(C):
    lo, hi = L["s5"]; users = list(range(lo, lo + C)); assert users[-1] <= hi, "S5 id range too small for C connections"
    npairs = min(CFG["S5_PAIRS"], C // 2); pairs = [(users[2 * i], users[2 * i + 1]) for i in range(npairs)]
    arrivals, ready, failed = {}, [0], [0]
    rec = []
    sse_sess = aiohttp.ClientSession(connector=aiohttp.TCPConnector(limit=0), timeout=aiohttp.ClientTimeout(total=None, sock_read=None))
    async def reader(uid):
        try:
            async with sse_sess.get(BASE + "/api/v1/notifications/stream",
                                    headers={"Authorization": "Bearer " + token(uid), "Accept": "text/event-stream"}) as r:
                if r.status != 200: failed[0] += 1; return
                ev = None
                async for raw in r.content:
                    line = raw.decode("utf-8", "ignore").strip()
                    if line.startswith(":") and "connected" in line: ready[0] += 1
                    elif line.startswith("event:"): ev = line[6:].strip()
                    elif line.startswith("data:") and ev == "match.created":
                        arrivals[(uid, json.loads(line[5:])["match_id"])] = time.perf_counter()
        except asyncio.CancelledError: raise
        except Exception: failed[0] += 1
    readers = [asyncio.create_task(reader(u)) for u in users]
    t0 = time.time()
    while ready[0] + failed[0] < C and time.time() - t0 < 90: await asyncio.sleep(0.2)
    await asyncio.sleep(1.0)
    java_thr = psutil.Process(APP_PID).num_threads(); java_rss = psutil.Process(APP_PID).memory_info().rss / 2**20

    sent = {}   # match_id -> (a, b, t_send)
    async with aiohttp.ClientSession(connector=aiohttp.TCPConnector(limit=0), timeout=aiohttp.ClientTimeout(total=60)) as sess:
        async def trigger(a, b):
            await call(sess, rec, "POST /swipes", "POST", "/api/v1/swipes", a, {"target_id": b, "action": "like"}, ok=(201, 409), tag="first")
            t_send = time.perf_counter()
            st, data = await call(sess, rec, "POST /swipes", "POST", "/api/v1/swipes", b, {"target_id": a, "action": "like"}, ok=(201, 409), tag="second")
            try: sent[json.loads(data)["match"]["id"]] = (a, b, t_send)
            except Exception: pass
        tasks = []
        for a, b in pairs:
            tasks.append(asyncio.create_task(trigger(a, b))); await asyncio.sleep(1.0 / CFG["S5_RATE"])
        await asyncio.gather(*tasks)
    await asyncio.sleep(8.0)    # wait for late events
    delays, lost = [], 0
    for mid, (a, b, ts) in sent.items():
        for u in (a, b):
            t = arrivals.get((u, mid))
            if t is None: lost += 1
            else: delays.append((t - ts) * 1000.0)
    for t in readers: t.cancel()
    await asyncio.gather(*readers, return_exceptions=True); await sse_sess.close()
    n_exp = 2 * len(sent)
    return dict(connections=C, connected_ok=ready[0], connect_failed=failed[0], matches=len(sent), events_expected=n_exp,
                events_lost=lost, loss_pct=100.0 * lost / max(n_exp, 1),
                delay_p50_ms=pct(delays, 50), delay_p95_ms=pct(delays, 95), delay_p99_ms=pct(delays, 99), delay_max_ms=max(delays) if delays else float("nan"),
                java_threads=java_thr, java_rss_mb=java_rss)

def s5():
    rows = []
    lo, hi = L["s5"]
    for C in CFG["S5_CONNS"]:
        clean_range(lo, hi)
        mon = Monitor(); mon.start()
        try: row = arun(s5_level(C))
        finally: mon.stop()
        row.update({k: v for k, v in mon.summary().items() if k in ("java_cores", "pg_cores", "client_cores")})
        rows.append(row); print(row)
    OUT["S5"] = pd.DataFrame(rows); OUT["S5"].to_csv(WORK / "s5_sse.csv", index=False)

# ## S6 – mixed user sessions
# Each client loop: `GET /recommendations?limit=20` → swipe the first 5 recommended profiles (40% like, 60% pass) → 20%
# chance of `GET /matches`. Swiping exactly what is recommended grows each history in id order, so low ids get most swipes.

async def session_worker(sess, rec, rng, i):
    uid = rng.randint(*L["pool_b"])
    st, data = await call(sess, rec, "GET /recommendations", "GET", "/api/v1/recommendations?limit=20", uid)
    items = []
    if st == 200:
        try: items = json.loads(data)["items"]
        except Exception: pass
    for it in items[:5]:
        act = "like" if rng.random() < 0.4 else "pass"
        await call(sess, rec, "POST /swipes", "POST", "/api/v1/swipes", uid, {"target_id": it["id"], "action": act}, ok=(201, 409))
    if rng.random() < 0.2:
        await call(sess, rec, "GET /matches", "GET", "/api/v1/matches?limit=20&offset=0", uid)

def s6():
    res_all = []
    for c in CFG["S6_CONC"]:
        _, res = run_step("S6_mixed_sessions", c, c, session_worker, extra=dict(concurrency=c), show=False, by_tag=False)
        res_all.append(res)
    show(pd.concat(res_all), ["concurrency", "name", "count", "rps", "err_pct", "p50_ms", "p95_ms", "p99_ms", "java_cores", "pg_cores", "client_cores", "lock_waiters_mean"])

# ## S7 – chat per match
# Sending runs `SELECT … FOR UPDATE` on the `matches` row (to serialize with unmatch) until commit. Five measurements:
# - S7a: sends spread over many matches (baseline).
# - S7b: every client sends to one match, so sends serialize on its lock. Compare with S7a for the per-match lock cost.
# - S7c: `GET messages` (latest page, and a deep page via `before`) by history size.
# - S7d: unmatch racing sends: every send that starts after DELETE returned must get 404; no 5xx.
# - S7e: polling load: P users call `GET messages` every S7_POLL_S s (ideal load = P / period req/s).

def chat_matches():
    # active matches in the S5 range above its connections; shared by S7 and S8, created once per run
    global CHAT
    if CHAT is None:
        lo5, hi5 = L["s5"]
        M = max(0, min(CFG["S7_MATCHES"], (hi5 - (lo5 + max(CFG["S5_CONNS"]))) // 2))
        n_hist = len(CFG["S7_HIST"]) * 8
        assert M >= 1 + n_hist + CFG["S7_CANCEL"] + 5, f"Only {M} matches fit, too few for S7: raise N_USERS or lower S7_*"
        clean_range(lo5, hi5)
        c0 = hi5 - 2 * M + 1
        db("INSERT INTO matches(user_a_id,user_b_id,status,created_at) SELECT g, g+1, 'ACTIVE', now() FROM generate_series(%s,%s,2) g", (c0, hi5 - 1))
        ch = db("select id,user_a_id,user_b_id from matches where user_a_id>=%s order by id", (c0,), fetch=True)
        CHAT = dict(HOT=ch[0], HIST={H: ch[1 + 8 * i: 9 + 8 * i] for i, H in enumerate(CFG["S7_HIST"])},
                    CANCEL_SET=ch[-CFG["S7_CANCEL"]:], SPREAD=ch[1 + n_hist: -CFG["S7_CANCEL"]])
        print(f"S7: {M} matches | spread={len(CHAT['SPREAD'])} hist={n_hist} cancel={len(CHAT['CANCEL_SET'])}")
    return CHAT

# chat sends need a fresh idempotency_key since #15 (UUID; 32-bit integer since #36); older commits ignore the field
def msg_body(): return {"content": "xin chào " + "x" * 40, "idempotency_key": harness.chat_key(INT_KEYS)}

def send_worker_for(matches):
    async def w(sess, rec, rng, i):
        mid, a, b = matches[rng.randrange(len(matches))] if len(matches) > 1 else matches[0]
        await call(sess, rec, "POST /messages", "POST", f"/api/v1/matches/{mid}/messages", a if rng.random() < .5 else b, msg_body(), ok=(201,))
    return w

async def s7d_once(cancel_set):
    rec = []; viol = dict(sent_after_unmatch_accepted=0, bad_status=0, unmatch_failed=0); chk = dict(n=0)
    async with aiohttp.ClientSession(connector=aiohttp.TCPConnector(limit=0), timeout=aiohttp.ClientTimeout(total=120)) as sess:
        async def one(mid, a, b):
            t_del_end = [None]
            async def deleter():
                await asyncio.sleep(random.random() * 0.03)
                st, _ = await call(sess, rec, "DELETE /matches", "DELETE", f"/api/v1/matches/{mid}", a, ok=(204,))
                t_del_end[0] = time.perf_counter()
                if st != 204: viol["unmatch_failed"] += 1
            async def sender(k):
                for j in range(6):
                    t_start = time.perf_counter()
                    st, _ = await call(sess, rec, "POST /messages", "POST", f"/api/v1/matches/{mid}/messages", b if (k + j) % 2 else a, msg_body(), ok=(201, 404))
                    if st not in (201, 404): viol["bad_status"] += 1
                    if st == 201 and t_del_end[0] is not None and t_start > t_del_end[0]: viol["sent_after_unmatch_accepted"] += 1
                    if t_del_end[0] is not None and t_start > t_del_end[0]: chk["n"] += 1
            await asyncio.gather(deleter(), *[sender(k) for k in range(4)])
        await asyncio.gather(*[one(*m) for m in cancel_set])
    viol["requests_after_unmatch_checked"] = chk["n"]
    return viol, pd.DataFrame(rec, columns=COLS)

S7D_INFO = ("requests_after_unmatch_checked",)   # S7d keys that are not violations

def s7():
    ch = chat_matches()
    c = CFG["S7_CONC"]
    _, S7a = run_step("S7a_send_spread", c, c, send_worker_for(ch["SPREAD"]), extra=dict(concurrency=c), show=False, by_tag=False)
    _, S7b = run_step("S7b_send_hot_match", c, c, send_worker_for([ch["HOT"]]), extra=dict(concurrency=c), show=False, by_tag=False)

    # ---- S7c: history reads by size ----
    for H, ms in ch["HIST"].items():
        if H > 0:
            db("INSERT INTO messages(match_id,sender_id,content,created_at) SELECT m.id, m.user_a_id, 'tin '||g, now() FROM matches m, generate_series(1,%s) g WHERE m.id = ANY(%s)", (H, [m[0] for m in ms]))
        cur_ids = {m[0]: db("select coalesce(min(id),0), coalesce(max(id),0) from messages where match_id=%s", (m[0],), fetch=True)[0] for m in ms}
        async def w(sess, rec, rng, i, ms=ms, H=H, cur_ids=cur_ids):
            mid, a, b = ms[rng.randrange(len(ms))]
            await call(sess, rec, "GET /messages latest", "GET", f"/api/v1/matches/{mid}/messages?limit=20", a, tag=f"H={H}")
            lo_id, hi_id = cur_ids[mid]
            if H > 0:
                await call(sess, rec, "GET /messages deep", "GET", f"/api/v1/matches/{mid}/messages?limit=20&before={(lo_id + hi_id) // 2}", a, tag=f"H={H}")
        run_step("S7c_list_history", H, c, w, extra=dict(history=H), show=False)

    # ---- S7d: unmatch racing sends ----
    v7d, df7d = arun(s7d_once(ch["CANCEL_SET"]))
    v7d["http_5xx_or_exc"] = int((~df7d.status.between(200, 499)).sum())
    OUT["S7d"] = pd.Series(v7d, name="S7d"); OUT["S7d"].to_csv(WORK / "s7d_unmatch_consistency.csv")
    print("S7d (violations expected 0):", v7d)

    # ---- S7e: polling load ----
    res_all = []
    for P in CFG["S7_POLLERS"]:
        started = set()
        async def w(sess, rec, rng, i, started=started):
            if i not in started:
                started.add(i); await asyncio.sleep(rng.random() * CFG["S7_POLL_S"])
            mid, a, b = ch["SPREAD"][i % len(ch["SPREAD"])]
            await call(sess, rec, "GET /messages poll", "GET", f"/api/v1/matches/{mid}/messages?limit=20", a)
            await asyncio.sleep(CFG["S7_POLL_S"])
        _, res = run_step("S7e_polling", P, P, w, extra=dict(pollers=P, ideal_rps=P / CFG["S7_POLL_S"]), show=False, by_tag=False)
        res_all.append(res)
    show(pd.concat(res_all), ["pollers", "ideal_rps", "rps", "err_pct", "p50_ms", "p95_ms", "p99_ms", "java_cores", "pg_cores", "client_cores"])
    show(pd.concat([S7a.assign(case="spread"), S7b.assign(case="hot_match")]),
         ["case", "count", "rps", "err_pct", "p50_ms", "p95_ms", "p99_ms", "lock_waiters_mean", "lock_waiters_max", "pg_cores"])

# ## S8 – rate limiting (Phase 2, Issue #17, synthetic model)
# RL_TRIALS independent trials comparing: (1) limiter off, (2) limiter on with modeled normal traffic (RL-1a/RL-1b),
# (3) sustained abuse (RL-2a: ≥72 swipes/60 s, RL-2b: ≥24 messages/60 s), (4) burst abuse (RL-3a: ≥24 swipes/10 s,
# RL-3b: ≥12 messages/10 s) with same-IP account isolation (RL-4) and recovery after `Retry-After` (RL-5), and (5) normal
# reads alongside abuse (effect on chat reads and recommendations). Every row is labeled `SYNTHETIC_PHASE2_MODEL`: not
# production numbers.

RL_PROFILE_SOURCE = "SYNTHETIC_PHASE2_MODEL"
RL_TRIALS = 1 if QUICK else 3
RL_SUSTAINED_S = 10.0 if QUICK else 60.0
RL_BURST_S = 10.0

def _pg_user_writes():
    db("select pg_stat_force_next_flush()")
    db("select pg_stat_clear_snapshot()")
    return int(db("select coalesce(sum(n_tup_ins + n_tup_upd + n_tup_del), 0) from pg_stat_user_tables", fetch=True)[0][0])

def _pg_active_conns():
    return int(db("select count(*) from pg_stat_activity where datname='heartlink' and state='active' and pid<>pg_backend_pid()", fetch=True)[0][0])

async def _rl_call(sess, method, path, uid, body=None):
    t0 = time.perf_counter()
    st, retry_after = -1, None
    try:
        async with sess.request(method, BASE + path, json=body,
                                headers={"Authorization": "Bearer " + token(uid)}) as r:
            await r.read()
            st = r.status
            ra = r.headers.get("Retry-After")
            if ra is not None and ra.isdigit():
                retry_after = int(ra)
    except Exception:
        pass
    return st, (time.perf_counter() - t0) * 1000.0, retry_after

def _pct(vals, q):
    return round(float(np.percentile(vals, q)), 3) if vals else None

async def _run_s8_trial(trial_idx, rate_limit_enabled, rl_users, rl_matches):
    rng = random.Random(CFG["SEED"] * 100 + trial_idx)
    app_proc = psutil.Process(APP_PID)
    rows = []

    async def measure(scenario, coro_fn, is_normal=False):
        writes0 = _pg_user_writes()
        c0 = app_proc.cpu_times()
        t0 = time.perf_counter()
        active_samples = []
        done = False
        async def poll_pg():
            while not done:
                active_samples.append(_pg_active_conns())
                await asyncio.sleep(0.5)
        poller = asyncio.create_task(poll_pg())
        res = await coro_fn()
        done = True
        await poller
        elapsed = max(1e-6, time.perf_counter() - t0)
        c1 = app_proc.cpu_times()
        writes1 = _pg_user_writes()
        acc = [x[1] for x in res if x[0] in (200, 201)]
        rej = [x[1] for x in res if x[0] == 429]
        oth = [x for x in res if x[0] not in (200, 201, 429)]
        ras = [x[2] for x in res if x[0] == 429 and x[2] is not None]
        tot = len(res)
        row = dict(
            profile_source=RL_PROFILE_SOURCE,
            trial=trial_idx,
            limiter_enabled=rate_limit_enabled,
            scenario=scenario,
            commit_sha=SHA,
            script_commit=SCRIPT_COMMIT,
            total_requests=tot,
            accepted_count=len(acc),
            rejected_429_count=len(rej),
            other_error_count=len(oth),
            accepted_rps=round(len(acc) / elapsed, 3),
            rejected_rps=round(len(rej) / elapsed, 3),
            false_positive_pct=round((100.0 * len(rej) / tot), 4) if (is_normal and tot) else None,
            accepted_p50_ms=_pct(acc, 50),
            accepted_p95_ms=_pct(acc, 95),
            accepted_p99_ms=_pct(acc, 99),
            rejected_p50_ms=_pct(rej, 50),
            rejected_p95_ms=_pct(rej, 95),
            rejected_p99_ms=_pct(rej, 99),
            jvm_cpu_cores=round(((c1.user + c1.system) - (c0.user + c0.system)) / elapsed, 4),
            jvm_rss_mb=round(app_proc.memory_info().rss / (1024 * 1024), 2),
            pg_active_conns_mean=round(float(np.mean(active_samples)), 3) if active_samples else 0.0,
            pg_write_delta=writes1 - writes0,
            retry_after_min_s=min(ras) if ras else None,
            retry_after_median_s=float(np.median(ras)) if ras else None,
            retry_after_max_s=max(ras) if ras else None,
        )
        rows.append(row)
        return row

    conn = aiohttp.TCPConnector(limit=0)
    async with aiohttp.ClientSession(connector=conn, timeout=aiohttp.ClientTimeout(total=30)) as sess:
        u_norm_s, u_ab_s, u_iso_b, u_sus_s, u_mix_ab, u_mix_norm = rl_users[:6]
        (m_norm, u_norm_m, _), (m_ab, u_ab_m, _), (m_iso, u_sus_m, _) = rl_matches[:3]
        # clear earlier S8 swipes of these users, so repeated trials and off/on runs never collide on 409
        db("delete from swipes where swiper_id = ANY(%s)", (rl_users[:6],))
        # targets start at id 1: inside [1, N_USERS] and disjoint from rl_users near N_USERS
        tgt_base = 1

        # 1. Modeled normal traffic (RL-1a swipe + RL-1b message, 10 s slice in QUICK or full 60 s)
        async def normal_swipe():
            n = 4 if QUICK else 12
            step = (RL_SUSTAINED_S / n)
            out = []
            for k in range(n):
                out.append(await _rl_call(sess, "POST", "/api/v1/swipes", u_norm_s,
                                          {"target_id": tgt_base + k, "action": "like"}))
                if k + 1 < n: await asyncio.sleep(step)
            return out
        await measure("RL-1a_normal_swipe", normal_swipe, is_normal=True)

        async def normal_msg():
            n = 2 if QUICK else 4
            step = (RL_SUSTAINED_S / n)
            out = []
            for k in range(n):
                out.append(await _rl_call(sess, "POST", f"/api/v1/matches/{m_norm}/messages", u_norm_m,
                                          {"content": f"synthetic-normal-{trial_idx}-{k}", "idempotency_key": harness.chat_key(INT_KEYS)}))
                if k + 1 < n: await asyncio.sleep(step)
            return out
        await measure("RL-1b_normal_message", normal_msg, is_normal=True)

        if rate_limit_enabled:
            # 2. Burst abuse (RL-3a swipe >=24/10s, RL-3b msg >=12/10s) + RL-4 account isolation + RL-5 recovery
            async def burst_swipe():
                out = []
                for k in range(24):
                    out.append(await _rl_call(sess, "POST", "/api/v1/swipes", u_ab_s,
                                              {"target_id": tgt_base + 100 + k, "action": "like"}))
                    await asyncio.sleep(0.05)
                return out
            r_bs = await measure("RL-3a_burst_abuse_swipe", burst_swipe)

            # RL-4: u_iso_b behind the same 127.0.0.1 IP while u_ab_s is throttled
            async def iso_normal():
                out = []
                for k in range(4):
                    out.append(await _rl_call(sess, "POST", "/api/v1/swipes", u_iso_b,
                                              {"target_id": tgt_base + 200 + k, "action": "like"}))
                return out
            await measure("RL-4_shared_ip_isolation", iso_normal, is_normal=True)

            # RL-5: recovery after Retry-After
            if r_bs["retry_after_max_s"]:
                await asyncio.sleep(r_bs["retry_after_max_s"] + 0.25)
                st_rec, _, _ = await _rl_call(sess, "POST", "/api/v1/swipes", u_ab_s,
                                              {"target_id": tgt_base + 300, "action": "like"})
                r_bs["recovery_ok"] = (st_rec == 201)

            async def burst_msg():
                out = []
                for k in range(12):
                    out.append(await _rl_call(sess, "POST", f"/api/v1/matches/{m_ab}/messages", u_ab_m,
                                              {"content": f"synthetic-burst-{trial_idx}-{k}", "idempotency_key": harness.chat_key(INT_KEYS)}))
                    await asyncio.sleep(0.05)
                return out
            await measure("RL-3b_burst_abuse_message", burst_msg)

            # 3. Sustained abuse (RL-2a >=72/60s swipe, RL-2b >=24/60s msg)
            if not QUICK:
                async def sustained_swipe():
                    out = []
                    for k in range(72):
                        out.append(await _rl_call(sess, "POST", "/api/v1/swipes", u_sus_s,
                                                  {"target_id": tgt_base + 400 + k, "action": "like"}))
                        await asyncio.sleep(0.80)
                    return out
                await measure("RL-2a_sustained_abuse_swipe", sustained_swipe)

                async def sustained_msg():
                    out = []
                    for k in range(24):
                        out.append(await _rl_call(sess, "POST", f"/api/v1/matches/{m_iso}/messages", u_sus_m,
                                                  {"content": f"synthetic-sustained-{trial_idx}-{k}", "idempotency_key": harness.chat_key(INT_KEYS)}))
                        await asyncio.sleep(2.40)
                    return out
                await measure("RL-2b_sustained_abuse_message", sustained_msg)

            # 4. Mixed load: abusive swipe bursts alongside normal chat reads + recommendations
            async def mixed_impact():
                read_lats, rec_lats, ab_out = [], [], []
                read_rec_total = read_rec_429 = read_rec_other = 0
                async def abuser():
                    for k in range(48):
                        ab_out.append(await _rl_call(sess, "POST", "/api/v1/swipes", u_mix_ab,
                                                     {"target_id": tgt_base + 600 + k, "action": "like"}))
                        await asyncio.sleep(0.05)
                async def reader():
                    nonlocal read_rec_total, read_rec_429, read_rec_other
                    for _ in range(20):
                        # parenthesized: `await f()[:2]` would slice the coroutine
                        for st, lat, bucket in (
                            (*(await _rl_call(sess, "GET", f"/api/v1/matches/{m_norm}/messages?limit=20", u_norm_m))[:2], read_lats),
                            (*(await _rl_call(sess, "GET", "/api/v1/recommendations?limit=20", u_mix_norm))[:2], rec_lats),
                        ):
                            read_rec_total += 1
                            if st == 200: bucket.append(lat)
                            elif st == 429: read_rec_429 += 1
                            else: read_rec_other += 1
                        await asyncio.sleep(0.10)
                await asyncio.gather(abuser(), reader())
                rows.append(dict(
                    profile_source=RL_PROFILE_SOURCE, trial=trial_idx, limiter_enabled=True,
                    scenario="RL-mixed_read_rec_impact",
                    commit_sha=SHA, script_commit=SCRIPT_COMMIT,
                    chat_read_p95_ms=_pct(read_lats, 95), rec_p95_ms=_pct(rec_lats, 95),
                    total_requests=read_rec_total, accepted_count=len(read_lats) + len(rec_lats),
                    rejected_429_count=read_rec_429, other_error_count=read_rec_other,
                ))
                return ab_out
            await measure("RL-mixed_abusive_swipes", mixed_impact)

    return rows

def s8():
    global APP_PID
    # isolated accounts near the top of the id range and active chat matches, apart from S1–S7's ranges
    rl_base = CFG["N_USERS"] - 2500
    rl_users = list(range(rl_base, rl_base + 20))
    rl_matches = list(chat_matches()["SPREAD"][:3])
    rows = []
    for enabled in (False, True):
        for t in range(1, RL_TRIALS + 1):
            APP_PID = harness.restart_app(SHA, WORK / f"app_rl_{'on' if enabled else 'off'}_t{t}.log", enabled)
            rows.extend(arun(_run_s8_trial(t, enabled, rl_users, rl_matches)))
    df = pd.DataFrame(rows)
    df.to_csv(WORK / "rate_limit_trials.csv", index=False)
    agg = df.groupby(["limiter_enabled", "scenario"]).agg(
        trials=("trial", "count"),
        accepted_med=("accepted_count", "median"),
        rejected_429_med=("rejected_429_count", "median"),
        accepted_p95_med=("accepted_p95_ms", "median"),
        accepted_p95_min=("accepted_p95_ms", "min"),
        accepted_p95_max=("accepted_p95_ms", "max"),
        rejected_p95_med=("rejected_p95_ms", "median"),
        pg_write_delta_med=("pg_write_delta", "median"),
    ).reset_index()
    agg["profile_source"] = RL_PROFILE_SOURCE
    (WORK / "rate_limit_summary.json").write_text(
        json.dumps(dict(profile_source=RL_PROFILE_SOURCE, trials=RL_TRIALS, commit_sha=SHA, script_commit=SCRIPT_COMMIT,
                        summary=agg.to_dict(orient="records")), indent=2, default=str),
        encoding="utf-8",
    )
    OUT["S8"] = agg
    print(agg.to_string(index=False))

SCENARIO_FN = dict(S1=s1, S2=s2, S3=s3, S4=s4, S5=s5, S6=s6, S7=s7, S8=s8)

# ## 3. Run one measurement
# Per commit and run: fresh stack (rate limiter off), smoke test, seed, warm-up, then the selected scenarios in order.

def nan(v): return float("nan") if v is None else float(v)

def run_once(sha, work):
    global SHA, WORK, APP_PID, PG_PID, ROWS, USED, CHAT, OUT
    SHA, WORK = sha, work
    ROWS, USED, CHAT, OUT = [], set(), None, {}
    _tok.clear()
    APP_PID, PG_PID = harness.start_stack(sha, work / "app.log", CFG["PG_OPTS"], rate_limit=False)
    smoke()
    seed()
    for s in SCENARIOS:
        print(f"\n--- {s}")
        SCENARIO_FN[s]()
    pd.DataFrame(ROWS).to_csv(work / "summary.csv", index=False)

    # comparison rows: latency and throughput per closed-loop step, S1 SQL time, S5 delivery, S8 medians over trials
    rows = []
    for r in ROWS:
        g = f"{r['scenario']} {r['level']} {r['name']}" + ("" if r["tag"] in ("", "all") else f" {r['tag']}")
        rows += [dict(group=g, metric=k, value=nan(r[k])) for k in ("rps", "p50_ms", "p95_ms", "p99_ms", "err_pct", "db_exec_ms", "likers_exec_ms") if k in r]
    if "S5" in OUT:
        for _, r in OUT["S5"].iterrows():
            rows += [dict(group=f"S5 {r.connections} connections", metric=k, value=nan(r[k]))
                     for k in ("delay_p50_ms", "delay_p95_ms", "delay_p99_ms", "loss_pct", "java_rss_mb")]
    if "S8" in OUT:
        for _, r in OUT["S8"].iterrows():
            rows += [dict(group=f"S8 limiter {'on' if r.limiter_enabled else 'off'} {r.scenario}", metric=k, value=nan(r[k]))
                     for k in ("accepted_med", "rejected_429_med", "accepted_p95_med")]

    # violations, every count expected 0
    audits = {}
    if "S3" in OUT:
        audits.update({f"S3 {k}": int(v) for k, v in OUT["S3"].drop(columns=list(S3_INFO)).sum().items()})
    if "S7d" in OUT:
        audits.update({f"S7d {k}": int(v) for k, v in OUT["S7d"].drop(list(S7D_INFO)).items()})
    audits = pd.Series(audits, name="count", dtype=int)
    audits.to_csv(work / "audits.csv")
    if len(audits): print("Violations (expected 0):", int(audits.sum()))
    return dict(rows=pd.DataFrame(rows), audits=audits, violations=int(audits.sum()))

# ## 4. Report
# `results/report-<time>-<label>.md`: host, settings, every finished run and, once all runs are done, the comparison
# (median [min–max] per commit, Δ against the first commit).

def env_info(ref, sha, run_id):
    return dict(when=time.strftime("%Y-%m-%d %H:%M:%S"), quick_mode=QUICK, ref=ref, commit=sha, run_id=run_id,
                script_commit=SCRIPT_COMMIT, cfg=CFG, host=HOST, stack=harness.stack_info(CFG["PG_OPTS"]),
                postgres=db("select version()", fetch=True)[0][0],
                app_defaults="Spring Boot defaults: HikariCP pool=10, Tomcat threads=200")

def write_report():
    total = RUNS * len(REFS)
    settings = [("Commits", ", ".join(f"{r} ({SHAS[r][:12]})" for r in REFS)), ("Scenarios", ", ".join(SCENARIOS)),
                ("Runs per commit", RUNS), ("Seeded users", CFG["N_USERS"]),
                ("Warmup / measured per level (s)", f"{CFG['WARMUP']} / {CFG['DURATION']}"),
                ("JVM", CFG["JVM_OPTS"]), ("PostgreSQL", CFG["PG_OPTS"]), ("stress.py commit", SCRIPT_COMMIT[:12])]
    out = [f"# Heartlink stress suite: {'Kaggle' if ON_KAGGLE else 'local'}"
           + (" (QUICK: pipeline check only, do not report these numbers)" if QUICK else ""), "",
           f"Started {START}, updated {time.strftime('%Y%m%d-%H%M%S')}. Runs finished: {len(ALL)} of {total}.", "",
           "## 0. Host", "", md_table(pd.DataFrame(list(HOST.items()), columns=["Spec", "Value"])), "",
           "## 1. Settings", "", md_table(pd.DataFrame(settings, columns=["Setting", "Value"])), "",
           "## 2. Runs", "", "Per-scenario tables are in each run's archive (`summary.csv`, `s3_correctness.csv`, `s5_sse.csv`, "
           "`s7d_unmatch_consistency.csv`, `rate_limit_trials.csv`).", ""]
    for r in ALL:
        status = f"{r['violations']} violation(s)" if r["violations"] else "no violations"
        out += [f"- {r['ref']} run {r['run']}/{RUNS}: {status}, archive `{r['work'].name}.zip`"]
    out += ["", "## 3. Comparison", ""]
    if len(ALL) < total:
        out.append(f"Pending: {total - len(ALL)} run(s) left.")
    else:
        out += ["Median [min–max] per commit; Δ against the first commit. Group = scenario, level, endpoint, tag.", ""] \
               + harness.comparison(ALL, REFS)
    REPORT_PATH.write_text("\n".join(out) + "\n")

# ## 5. Run all commits
# Commits alternate; the report is rewritten after every run.

LABEL = "stress" + ("" if SCENARIOS == ALL_SCENARIOS else "-" + "".join(SCENARIOS)) + ("-quick" if QUICK else "")
START = time.strftime("%Y%m%d-%H%M%S")
REPORT_PATH = RESULTS_ROOT / f"report-{START}-{LABEL}.md"
ALL = []   # one entry per finished run
try:
    for i in range(RUNS):
        for ref in REFS:
            sha = SHAS[ref]
            run_id = time.strftime("%Y%m%d-%H%M%S") + f"-{ref.replace('/', '_')}-{LABEL}"
            work = RESULTS_ROOT / run_id; work.mkdir(parents=True, exist_ok=True)
            print(f"\n===== {ref} ({sha[:12]}) run {i + 1}/{RUNS} | {work}")
            res = run_once(sha, work)
            res["rows"].to_csv(work / "metrics.csv", index=False)
            (work / "env.json").write_text(json.dumps(env_info(ref, sha, run_id), indent=2, ensure_ascii=False, default=str))
            harness.save_logs(work)
            harness.stop_stack()
            # one file per run to download from Kaggle; the report stays outside the zip
            shutil.make_archive(str(work), "zip", work.parent, work.name)
            shutil.rmtree(work)
            ALL.append(dict(res, ref=ref, run=i + 1, work=work))
            write_report()
finally:
    harness.stop_stack()
print("\nReport:", REPORT_PATH)
if QUICK: print("!!! QUICK mode: pipeline check only, do not report these numbers.")
