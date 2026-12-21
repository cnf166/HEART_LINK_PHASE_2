# Heartlink benchmark (local or Kaggle)
#
# Compares the commits in `HL_REFS` (baseline first) under simulated user traffic (`simulate_traffic.ts`).
#
# - Settings: `HL_REFS`, `HL_RUNS` (default 3), `HL_USERS` (default 2000), `HL_LIKE_P` (default 0.3). `HL_QUICK=1` = pipeline check only.
# - Swipe targets: `HL_TARGETS=recommendations` (default) or `hot`: `HL_HOT_SHARE` (default 0.2) of swipes go to the
#   `HL_HOT_N` (default 20) hot profiles, Zipf `HL_HOT_ZIPF` (default 1.2). Hot profiles are the highest user ids: outside
#   every seeded history and recommendation page, so the seed is the same for both modes; they do not swipe back.
# - `HL_MAX_INFLIGHT` (default 1000): requests k6 keeps open at once (split evenly over its VUs); further requests are
#   dropped and count as errors, so an overloaded server gives a saturated run instead of a collapsed load generator.
# - Local: `python bench.py` (Docker). Kaggle: bench.ipynb clones `HL_BRANCH` and runs this file; commits must be pushed.
# - Results: one zip per run, `results/<time>-<ref>-<label>.zip`, and one report per execution, `results/report-<time>-<label>.md`,
#   rewritten after every run.

import os, sys, json, time, math, random, shutil, subprocess, threading, hashlib, secrets
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))   # runpy (bench.ipynb) does not put this folder on the path
import harness
from harness import ON_KAGGLE, RESULTS_ROOT, BASE, HOST, db, dsn, token, md_table

QUICK = bool(int(os.environ.get("HL_QUICK", "0")))   # True = pipeline check only, do NOT report these numbers
REFS = os.environ.get("HL_REFS", "bench/baseline-liked-first,vinh/master").split(",")   # baseline first, then candidate(s)
RUNS = int(os.environ.get("HL_RUNS", "1" if QUICK else "3"))       # runs per commit
USERS = int(os.environ.get("HL_USERS", "100" if QUICK else "2000"))   # concurrent active users

BRANCH = os.environ.get("HL_BRANCH", "vinh/master")   # Kaggle: branch bench.ipynb clones to get this file

CFG = dict(
    REFS=REFS, RUNS=RUNS, USERS=USERS, ON_KAGGLE=ON_KAGGLE, BRANCH=BRANCH,
    PG_PORT=harness.PG_PORT, APP_PORT=harness.APP_PORT, JVM_OPTS=harness.JVM_OPTS,
    PG_OPTS="-c shared_buffers=512MB -c max_connections=200 -c max_wal_size=4GB",   # same in docker-compose.local.yml
    N_USERS=50_000, WARMUP=60, DURATION=300, DRAIN_S=30, LEAD_S=20, SEED=42,
    K6_VERSION="1.0.0", K6_WORKERS=max(40, USERS // 25), K6_CPUS="4-11",   # K6_CPUS: local only
    # behavior model
    SESSION_S=600, CYCLE_S=120, SWIPE_SHARE=0.7, SWIPE_GAP=(2.0, 5.0), LIKE_P=float(os.environ.get("HL_LIKE_P", "0.3")), RECS_LIMIT=20,
    POLL_S=2.0, SEND_S=20.0, MATCHES_S=120.0, NOTIF_S=300.0, REFRESH_S=3600.0, UNMATCH_S=3600.0, PROFILE_S=86400.0,
    SEED_MATCHES=3, SEED_MESSAGES=20,
    HISTORY_MAX=20000,   # past swipes per active user: log-uniform in 0..HISTORY_MAX
    TARGETS=os.environ.get("HL_TARGETS", "recommendations"), HOT_SHARE=float(os.environ.get("HL_HOT_SHARE", "0.2")),
    HOT_N=int(os.environ.get("HL_HOT_N", "20")), HOT_ZIPF=float(os.environ.get("HL_HOT_ZIPF", "1.2")),
    MAX_INFLIGHT=int(os.environ.get("HL_MAX_INFLIGHT", "1000")),   # requests k6 keeps open at once; more are dropped
)
assert CFG["TARGETS"] in ("recommendations", "hot"), "HL_TARGETS must be recommendations or hot"
if QUICK:
    CFG.update(N_USERS=3000, WARMUP=5, DURATION=20, DRAIN_S=10, K6_WORKERS=10, HISTORY_MAX=1000)
# hot ids must stay above seeded histories, chat partners and recommendation reach
assert CFG["N_USERS"] - CFG["HOT_N"] > max(CFG["HISTORY_MAX"], USERS * (1 + CFG["SEED_MATCHES"])), "N_USERS too small for the hot set"
WARMUP, DURATION = CFG["WARMUP"], CFG["DURATION"]
T_END = WARMUP + DURATION

print("ON_KAGGLE =", ON_KAGGLE, "| QUICK =", QUICK, "| REFS =", REFS, "| RUNS =", RUNS, "| USERS =", USERS,
      "| TARGETS =", CFG["TARGETS"], "| RESULTS =", RESULTS_ROOT)

# ## 0. Host, tools and build (harness.py)

harness.setup("pip install -q psycopg2-binary pyjwt psutil pandas numpy", k6_version=CFG["K6_VERSION"])
if ON_KAGGLE:
    # k6 opens loopback connections faster than closed ones leave TIME_WAIT; without this it runs out of local ports
    for kv in ("net.ipv4.ip_local_port_range=1024 65535", "net.ipv4.tcp_tw_reuse=1"):
        k, v = kv.split("=")
        r = subprocess.run(["sysctl", "-w", f"{k}={v}"], text=True, capture_output=True)
        print(kv, "->", "ok" if r.returncode == 0 else "NOT SET: " + (r.stderr or r.stdout).strip())

SHAS = {ref: harness.resolve(ref) for ref in REFS}
SCRIPT = harness.REPO_ROOT / "heartlink" / "benchmark" / "simulate_traffic.ts"
print(SHAS, f"| {SCRIPT.name} from", "branch " + BRANCH if ON_KAGGLE else "working tree")
harness.build(SHAS.values())

def start_stack(sha, log):
    # fresh database and app for the given commit, with slow statements and lock waits logged; returns (app pid, postgres pid)
    app_pid, pg_pid = harness.start_stack(sha, log, CFG["PG_OPTS"])
    db("ALTER SYSTEM SET log_min_duration_statement = 100")   # ms
    db("ALTER SYSTEM SET log_lock_waits = on")
    db("SELECT pg_reload_conf()")
    return app_pid, pg_pid

# ## 3. Helpers and monitor

import psutil, psycopg2
import numpy as np, pandas as pd

class Monitor(threading.Thread):
    def __init__(self, app_pid, pg_pid, interval=1.0):
        super().__init__(daemon=True)
        self.app, self.pg = psutil.Process(app_pid), psutil.Process(pg_pid)
        self.k6 = []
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
        prev = None
        conn = psycopg2.connect(dsn()); conn.autocommit = True
        cur = conn.cursor()
        while not self.ev.is_set():
            now = time.time()
            try: pgp = [self.pg] + self.pg.children(recursive=True)
            except psutil.Error: pgp = [self.pg]
            if not self.k6:   # k6 starts after the monitor; found by process name (also inside Docker)
                self.k6 = [p for p in psutil.process_iter(["name"]) if p.info["name"] == "k6"]
            a, b, c = self._use([self.app]), self._use(pgp), self._use(self.k6)
            # in use = checked out of the app's pool (running a statement or inside a transaction)
            cur.execute("""select count(*) filter (where state in ('active', 'idle in transaction')),
                                  count(*) filter (where wait_event_type = 'Lock')
                           from pg_stat_activity where application_name = 'PostgreSQL JDBC Driver'""")
            in_use, lock_wait = cur.fetchone()
            if prev and prev[3] is not None and self.k6:
                dt = max(now - prev[0], 1e-6)
                self.samples.append(dict(t=now, app_cores=max(0, (a[0] - prev[1]) / dt), db_cores=max(0, (b[0] - prev[2]) / dt),
                                         client_cores=max(0, (c[0] - prev[3]) / dt),
                                         app_rss_mb=a[1] / 2**20, db_rss_mb=b[1] / 2**20,
                                         conns_in_use=in_use, lock_waits=lock_wait))
            prev = (now, a[0], b[0], c[0] if self.k6 else None)
            self.ev.wait(self.interval)
        conn.close()
    def stop(self):
        self.ev.set(); self.join(timeout=5)

# ## 4. Seed data
# 50,000 users; active users are ids `1..USERS`, each with 3 seeded matches of 20 messages and past swipes: PASS on ids `1..H`, H log-uniform in 0..20,000.

HASH = "$2a$10$DuSMEmXqBUBN2MaSDuCix.pqSO30r5FflH..jSf2yTzCgygxHwqva"   # BCrypt("123456") from seed/seed.sql

def seed():
    N, U, K = CFG["N_USERS"], USERS, CFG["SEED_MATCHES"]
    assert U * (1 + K) <= N, "N_USERS too small for USERS active users and their seeded chat partners"
    db("TRUNCATE users RESTART IDENTITY CASCADE")
    db('''INSERT INTO users(email,password_hash,name,bio,created_at)
          SELECT 'u'||g||'@bench.test', %s, 'User '||g, 'bio '||g, now() FROM generate_series(1,%s) g''', (HASH, N))
    # partner of active user i, k-th match: U + K*(i-1) + k (distinct inactive users)
    db('''INSERT INTO matches(user_a_id,user_b_id,status,created_at)
          SELECT i, %s + %s*(i-1) + k, 'ACTIVE', now() FROM generate_series(1,%s) i, generate_series(1,%s) k''', (U, K, U, K))
    db('''INSERT INTO messages(match_id,sender_id,content,created_at)
          SELECT m.id, CASE WHEN g %% 2 = 0 THEN m.user_a_id ELSE m.user_b_id END, 'seed '||g, now()
          FROM matches m, generate_series(1,%s) g''', (CFG["SEED_MESSAGES"],))
    chats, hist_before = {}, {}   # active user -> seeded match ids; match id -> message id in the middle of its history
    for mid, a, lo, hi in db('''select m.id, m.user_a_id, min(x.id), max(x.id) from matches m join messages x on x.match_id = m.id
                                group by m.id, m.user_a_id''', fetch=True):
        chats.setdefault(a, []).append(mid); hist_before[mid] = (lo + hi) // 2
    refresh = {u: secrets.token_urlsafe(32) for u in range(1, U + 1)}
    uids = list(refresh)
    db('''INSERT INTO refresh_tokens(user_id, token_hash, expires_at, created_at)
          SELECT unnest(%s::bigint[]), unnest(%s::text[]), now() + interval '7 days', now()''',
       (uids, [hashlib.sha256(refresh[u].encode()).hexdigest() for u in uids]))
    # past swipes in id order, as recommendations serve them; most users have a few hundred, a few up to HISTORY_MAX
    r = random.Random(CFG["SEED"])
    history = {u: round(math.exp(r.uniform(0, math.log(CFG["HISTORY_MAX"] + 1)))) - 1 for u in range(1, U + 1)}
    db('''INSERT INTO swipes(swiper_id,target_id,action,created_at)
          SELECT h.u, t, 'PASS', now() - interval '1 day'
          FROM unnest(%s::bigint[], %s::int[]) h(u, n), generate_series(1, h.n) t WHERE t <> h.u''',
       (list(history), list(history.values())))
    # write out seeding's dirty pages and set visibility now, so checkpoints and autovacuum do not stall the measured window
    db("VACUUM ANALYZE")
    db("CHECKPOINT")
    print("users, matches, messages, refresh tokens, swipes:", db(
        "select (select count(*) from users), (select count(*) from matches), (select count(*) from messages), (select count(*) from refresh_tokens), (select count(*) from swipes)", fetch=True)[0])
    return dict(max_match=db("select coalesce(max(id),0) from matches", fetch=True)[0][0], chats=chats, hist_before=hist_before, refresh=refresh)

# ## 5. simulate_traffic (k6)

def k6_cmd(work, script):
    if ON_KAGGLE:
        return f"k6 run --quiet --no-usage-report {script}"
    return (f"docker run --rm --network host --cpuset-cpus {CFG['K6_CPUS']} --ulimit nofile=1048576:1048576"
            f" --user {os.getuid()}:{os.getgid()} -v {work}:/work:Z -w /work grafana/k6:{CFG['K6_VERSION']}"
            f" run --quiet --no-usage-report {script}")

def run_k6(work, seeded, app_pid, pg_pid):
    # returns (monitor, schedule start, deadlocks before the run)
    t0 = time.time() + CFG["LEAD_S"]   # the lead-in covers k6 startup and opening the streams
    seed_doc = dict(
        cfg=dict(base=BASE, t0=t0, warmup=WARMUP, duration=DURATION, drain=CFG["DRAIN_S"],
                 lead=CFG["LEAD_S"], users=USERS, workers=min(CFG["K6_WORKERS"], USERS), seed=CFG["SEED"], n_users=CFG["N_USERS"],
                 cycle_s=CFG["CYCLE_S"], swipe_share=CFG["SWIPE_SHARE"], swipe_gap=list(CFG["SWIPE_GAP"]), like_p=CFG["LIKE_P"],
                 recs_limit=CFG["RECS_LIMIT"], poll_s=CFG["POLL_S"], send_s=CFG["SEND_S"], matches_s=CFG["MATCHES_S"],
                 notif_s=CFG["NOTIF_S"], session_s=CFG["SESSION_S"], refresh_s=CFG["REFRESH_S"], unmatch_s=CFG["UNMATCH_S"],
                 profile_s=CFG["PROFILE_S"], targets=CFG["TARGETS"], hot_share=CFG["HOT_SHARE"], hot_n=CFG["HOT_N"],
                 hot_zipf=CFG["HOT_ZIPF"], max_inflight=math.ceil(CFG["MAX_INFLIGHT"] / min(CFG["K6_WORKERS"], USERS))),
        tokens={u: token(u) for u in range(1, USERS + 1)},
        refresh=seeded["refresh"], chats=seeded["chats"], hist_before=seeded["hist_before"],
        int_keys=harness.int_chat_keys(),
    )
    (work / "seed.json").write_text(json.dumps(seed_doc))
    shutil.copy(SCRIPT, work / SCRIPT.name)
    cmd = k6_cmd(work, SCRIPT.name)

    deadlocks0 = db("select deadlocks from pg_stat_database where datname='heartlink'", fetch=True)[0][0]
    mon = Monitor(app_pid, pg_pid); mon.start()
    try:
        k6 = subprocess.run(cmd, shell=True, cwd=work, text=True, capture_output=True,
                            timeout=CFG["LEAD_S"] + T_END + CFG["DRAIN_S"] + 600)
    finally:
        mon.stop()
    # stream requests end with a client timeout at the end of the run by design; show everything else
    k6_log = [l for l in k6.stderr.splitlines() if "request timeout" not in l]
    print(k6.stdout.strip(), f"| exit {k6.returncode} |", len(k6.stderr.splitlines()) - len(k6_log), "request-timeout warnings")
    print("\n".join(k6_log[-40:]))
    assert (work / "k6-summary.json").exists(), "k6 did not write its summary"
    return mon, t0, deadlocks0

# ## 6. Results
# A run is invalid if schedule lag p95 > 100 ms or streams held < users: the load generator, not the app, limited the run.
# A run is saturated if achieved < 95% of offered: the app could not serve the offered load. Saturated runs are kept.

ENDPOINTS = {"swipe": "POST /swipes", "chat_poll": "GET /messages (poll)", "recommendations": "GET /recommendations",
             "chat_send": "POST /messages", "chat_history": "GET /messages (history)", "matches": "GET /matches",
             "notifications": "GET /notifications", "login": "POST /auth/login", "profile_get": "GET /users/me",
             "refresh": "POST /auth/refresh", "unmatch": "DELETE /matches", "profile_update": "PATCH /users/me"}
SWIPE_SPLIT = {"swipe,target:hot": "POST /swipes (hot)", "swipe,target:cold": "POST /swipes (cold)"}

POOL_SIZE = 10   # HikariCP default; the app does not set it

def results(work, mon, t0):
    # returns (per-endpoint summary, resources)
    K6 = json.loads((work / "k6-summary.json").read_text())["metrics"]
    def k6v(metric, endpoint, stat):
        return K6.get(f"{metric}{{endpoint:{endpoint}}}", {}).get("values", {}).get(stat, float("nan"))
    def rows(names):
        out = []
        for key, name in names.items():
            n = k6v("offered", key, "count")
            if not n or n != n: continue
            out.append(dict(endpoint=name, offered_rps=n / DURATION, achieved_rps=k6v("completed", key, "count") / DURATION,
                            p50_ms=k6v("lat", key, "p(50)"), p95_ms=k6v("lat", key, "p(95)"), p99_ms=k6v("lat", key, "p(99)"),
                            # errors = offered requests without an expected response (bad status, failed, or cut off)
                            err_pct=100.0 * (n - k6v("errors", key, "fails")) / n, count=int(n)))
        return out
    summary = pd.DataFrame(rows(ENDPOINTS)).sort_values("offered_rps", ascending=False)
    summary = pd.concat([summary, pd.DataFrame([dict(endpoint="TOTAL", offered_rps=summary.offered_rps.sum(), achieved_rps=summary.achieved_rps.sum(),
        p50_ms=K6["lat"]["values"]["p(50)"], p95_ms=K6["lat"]["values"]["p(95)"], p99_ms=K6["lat"]["values"]["p(99)"],
        err_pct=(summary.err_pct * summary["count"]).sum() / summary["count"].sum(), count=summary["count"].sum())])], ignore_index=True)
    if CFG["TARGETS"] == "hot":
        summary = pd.concat([summary, pd.DataFrame(rows(SWIPE_SPLIT))], ignore_index=True)

    S = pd.DataFrame(mon.samples)
    S.assign(t=S.t - t0).round(3).to_csv(work / "samples.csv", index=False)   # t = seconds since schedule start
    S = S[(S.t >= t0 + WARMUP) & (S.t < t0 + T_END)]
    count = lambda m: K6.get(m, {}).get("values", {}).get("count", 0)
    resources = pd.DataFrame([dict(app_cores_mean=S.app_cores.mean(), app_cores_max=S.app_cores.max(), app_rss_mb_max=S.app_rss_mb.max(),
                                   db_cores_mean=S.db_cores.mean(), db_cores_max=S.db_cores.max(), db_rss_mb_max=S.db_rss_mb.max(),
                                   client_cores_mean=S.client_cores.mean(), client_cores_max=S.client_cores.max(),
                                   conns_in_use_mean=S.conns_in_use.mean(), conns_in_use_max=S.conns_in_use.max(),
                                   pool_full_s=int((S.conns_in_use >= POOL_SIZE).sum()), lock_waits_max=S.lock_waits.max(),
                                   sse_held=count("sse_held"), sse_failed=count("sse_failed"), dropped=count("dropped"),
                                   schedule_lag_p95_ms=K6.get("lag", {}).get("values", {}).get("p(95)", float("nan")))])
    print(summary.round(2).to_string(index=False))
    print(resources.round(2).T.to_string(header=False))
    tot = summary.iloc[-1]
    problems = []
    if not resources.schedule_lag_p95_ms[0] <= 100:
        problems.append(f"schedule lag p95 {resources.schedule_lag_p95_ms[0]:.0f} ms > 100 ms (k6 could not keep up)")
    if resources.sse_held[0] < USERS:
        problems.append(f"notification streams held {resources.sse_held[0]:.0f} of {USERS}")
    resources["invalid"] = "; ".join(problems)
    resources["saturated"] = (f"achieved {tot.achieved_rps:.1f} < 95% of offered {tot.offered_rps:.1f} req/s"
                              if not tot.achieved_rps >= 0.95 * tot.offered_rps else "")
    if problems:
        print("\n!!! INVALID RUN:", "; ".join(problems))
    if resources.saturated[0]:
        print("\n!!! SATURATED:", resources.saturated[0])
    return summary, resources

# ## 7. Correctness audits
# Every count must be 0.

CHECKS = {
 "missing_match": '''SELECT count(*) FROM swipes s1 JOIN swipes s2 ON s1.swiper_id=s2.target_id AND s1.target_id=s2.swiper_id
    WHERE s1.action='LIKE' AND s2.action='LIKE' AND s1.swiper_id<s1.target_id
    AND NOT EXISTS (SELECT 1 FROM matches m WHERE m.user_a_id=s1.swiper_id AND m.user_b_id=s1.target_id)''',
 "orphan_match": '''SELECT count(*) FROM matches m WHERE m.id > %(seed)s AND NOT EXISTS (
    SELECT 1 FROM swipes s1 JOIN swipes s2 ON s1.swiper_id=s2.target_id AND s1.target_id=s2.swiper_id
    WHERE s1.swiper_id=m.user_a_id AND s1.target_id=m.user_b_id AND s1.action='LIKE' AND s2.action='LIKE')''',
 "duplicate_pair": '''SELECT count(*) FROM (SELECT 1 FROM matches
    GROUP BY least(user_a_id,user_b_id), greatest(user_a_id,user_b_id) HAVING count(*)>1) t''',
 "non_canonical_pair": "SELECT count(*) FROM matches WHERE user_a_id>=user_b_id",
 "notification_mismatch": '''SELECT count(*) FROM matches m WHERE m.id > %(seed)s
    AND (SELECT count(*) FROM notifications n WHERE n.match_id=m.id) <> 2''',
}
PAIR_LIKE_CHECKS = {
 "pair_like_missing": '''SELECT count(*) FROM swipes s WHERE s.action='LIKE' AND NOT EXISTS (
    SELECT 1 FROM pair_likes p WHERE p.user_low_id=least(s.swiper_id,s.target_id) AND p.user_high_id=greatest(s.swiper_id,s.target_id)
    AND CASE WHEN s.swiper_id < s.target_id THEN p.low_likes ELSE p.high_likes END)''',
 "pair_like_orphan": '''SELECT count(*) FROM pair_likes p
    WHERE (p.low_likes AND NOT EXISTS (SELECT 1 FROM swipes s WHERE s.swiper_id=p.user_low_id AND s.target_id=p.user_high_id AND s.action='LIKE'))
       OR (p.high_likes AND NOT EXISTS (SELECT 1 FROM swipes s WHERE s.swiper_id=p.user_high_id AND s.target_id=p.user_low_id AND s.action='LIKE'))''',
}

def audit(seeded, deadlocks0):
    P = {"seed": seeded["max_match"]}
    checks = dict(CHECKS)
    if db("select to_regclass('public.pair_likes') is not null", fetch=True)[0][0]:
        checks.update(PAIR_LIKE_CHECKS)
    a = {k: db(q, P, fetch=True)[0][0] for k, q in checks.items()}
    a["deadlocks"] = db("select deadlocks from pg_stat_database where datname='heartlink'", fetch=True)[0][0] - deadlocks0
    a["matches_created"] = db("select count(*) from matches where id > %(seed)s", P, fetch=True)[0][0]
    audits = pd.Series(a, name="count")
    print(audits.to_string())
    print("Violations (expected 0):", int(audits.drop("matches_created").sum()))
    return audits

# ## 8. Run one measurement

def measure(sha, work, app_pid, pg_pid):
    seeded = seed()
    mon, t0, deadlocks0 = run_k6(work, seeded, app_pid, pg_pid)
    summary, resources = results(work, mon, t0)
    audits = audit(seeded, deadlocks0)
    summary.to_csv(work / "summary.csv", index=False)
    resources.to_csv(work / "resources.csv", index=False)
    audits.to_csv(work / "audits.csv")
    rows = [dict(group=r.endpoint, metric=k, value=r[k]) for _, r in summary.iterrows()
            for k in ("achieved_rps", "p50_ms", "p95_ms", "p99_ms", "err_pct")]
    rows += [dict(group="resources", metric=k, value=float(resources[k][0])) for k in resources.columns.drop(["invalid", "saturated"])]
    return dict(rows=pd.DataFrame(rows), summary=summary, resources=resources, audits=audits,
                invalid=resources.invalid[0], saturated=resources.saturated[0])

# ## 9. Report
# `results/report-<time>-<users>u.md`: host, settings, every finished run (valid or not) and, once all runs are valid, the comparison (median [min–max] per commit, Δ against the first commit).

def env_info(ref, sha, run_id):
    return dict(when=time.strftime("%Y-%m-%d %H:%M:%S"), quick_mode=QUICK, ref=ref, commit=sha, run_id=run_id, cfg=CFG,
                host=HOST, stack=harness.stack_info(CFG["PG_OPTS"]), k6_script=SCRIPT.read_text(), postgres=db("select version()", fetch=True)[0][0])

def write_report():
    total = RUNS * len(REFS)
    settings = [("Commits", ", ".join(f"{r} ({SHAS[r][:12]})" for r in REFS)), ("Active users", USERS), ("Runs per commit", RUNS),
                ("Seeded users", CFG["N_USERS"]), ("Warmup / measured / drain (s)", f"{WARMUP} / {DURATION} / {CFG['DRAIN_S']}"),
                ("k6 workers", min(CFG["K6_WORKERS"], USERS)), ("Max in-flight requests", CFG["MAX_INFLIGHT"]),
                ("Like probability", CFG["LIKE_P"]),
                ("Swipe targets", CFG["TARGETS"] + (f": {CFG['HOT_SHARE']:g} of swipes to ids {CFG['N_USERS'] - CFG['HOT_N'] + 1}..{CFG['N_USERS']}, Zipf {CFG['HOT_ZIPF']:g}"
                                                    if CFG["TARGETS"] == "hot" else "")), ("JVM", CFG["JVM_OPTS"]), ("PostgreSQL", CFG["PG_OPTS"]),
                ("Scenario", SCRIPT.name)]
    out = [f"# Heartlink benchmark: {USERS} users, {'Kaggle' if ON_KAGGLE else 'local'}"
           + (" (QUICK: pipeline check only, do not report these numbers)" if QUICK else ""), "",
           f"Started {START}, updated {time.strftime('%Y%m%d-%H%M%S')}. Runs finished: {len(ALL)} of {total}.", "",
           "## 0. Host", "", md_table(pd.DataFrame(list(HOST.items()), columns=["Spec", "Value"])), "",
           "## 1. Settings", "", md_table(pd.DataFrame(settings, columns=["Setting", "Value"])), "",
           "## 2. Runs", ""]
    for r in ALL:
        status = f"INVALID: {r['invalid']}" if r["invalid"] else f"saturated: {r['saturated']}" if r["saturated"] else "valid"
        out += [f"### {r['ref']} run {r['run']}/{RUNS}: {status}", "", f"Archive: `{r['work'].name}.zip`", "",
                md_table(r["summary"]), "",
                md_table(r["resources"].drop(columns=["invalid", "saturated"]).T.reset_index().set_axis(["Resource", "Value"], axis=1)), "",
                md_table(r["audits"].reset_index().set_axis(["Audit", "Count"], axis=1)), ""]
    out += ["## 3. Comparison", ""]
    if any(r["invalid"] for r in ALL):
        out.append("Not produced: a run was invalid.")
    elif len(ALL) < total:
        out.append(f"Pending: {total - len(ALL)} run(s) left.")
    else:
        out += ["Median [min–max] per commit; Δ against the first commit."
                + (" Saturated runs are included: the app could not serve their offered load." if any(r["saturated"] for r in ALL) else ""),
                ""] + harness.comparison(ALL, REFS)
    REPORT_PATH.write_text("\n".join(out) + "\n")

# ## 10. Run all commits
# Commits alternate; the report is rewritten after every run and the script stops at the first invalid run.

LABEL = (f"{USERS}u" + (f"-like{CFG['LIKE_P']:g}" if CFG["LIKE_P"] != 0.3 else "")
         + (f"-hot{CFG['HOT_SHARE']:g}x{CFG['HOT_N']}" if CFG["TARGETS"] == "hot" else "") + ("-quick" if QUICK else ""))
START = time.strftime("%Y%m%d-%H%M%S")
REPORT_PATH = RESULTS_ROOT / f"report-{START}-{LABEL}.md"
ALL = []   # one entry per finished run
try:
    for i in range(RUNS):
        for ref in REFS:
            sha = SHAS[ref]
            run_id = time.strftime("%Y%m%d-%H%M%S") + f"-{ref}-{LABEL}"
            work = RESULTS_ROOT / run_id; work.mkdir(parents=True, exist_ok=True)
            print(f"\n===== {ref} ({sha[:12]}) run {i + 1}/{RUNS} | {work}")
            app_pid, pg_pid = start_stack(sha, work / "app.log")
            res = measure(sha, work, app_pid, pg_pid)
            res["rows"].to_csv(work / "metrics.csv", index=False)
            (work / "env.json").write_text(json.dumps(env_info(ref, sha, run_id), indent=2, ensure_ascii=False, default=str))
            harness.save_logs(work)
            harness.stop_stack()
            # one file per run to download from Kaggle; the report stays outside the zip
            shutil.make_archive(str(work), "zip", work.parent, work.name)
            shutil.rmtree(work)
            ALL.append(dict(res, ref=ref, run=i + 1, work=work))
            write_report()
            if res["invalid"]:
                raise RuntimeError(f"Invalid run ({res['invalid']}); stopping. Report: {REPORT_PATH}")
finally:
    harness.stop_stack()
print("\nReport:", REPORT_PATH)
if QUICK: print("!!! QUICK mode: pipeline check only, do not report these numbers.")
