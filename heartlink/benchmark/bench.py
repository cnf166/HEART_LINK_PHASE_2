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

import os, sys, re, json, time, math, random, shutil, subprocess, threading, platform, resource, hashlib, secrets, statistics
from pathlib import Path

ON_KAGGLE = Path("/kaggle/working").exists()
QUICK = bool(int(os.environ.get("HL_QUICK", "0")))   # True = pipeline check only, do NOT report these numbers
REFS = os.environ.get("HL_REFS", "bench/baseline-liked-first,vinh/master").split(",")   # baseline first, then candidate(s)
RUNS = int(os.environ.get("HL_RUNS", "1" if QUICK else "3"))       # runs per commit
USERS = int(os.environ.get("HL_USERS", "100" if QUICK else "2000"))   # concurrent active users

BRANCH = os.environ.get("HL_BRANCH", "vinh/master")   # Kaggle: branch bench.ipynb clones to get this file
REPO_ROOT = Path(__file__).resolve().parents[2]
RESULTS_ROOT = Path("/kaggle/working/results") if ON_KAGGLE else REPO_ROOT / "heartlink" / "benchmark" / "results"
COMPOSE = REPO_ROOT / "heartlink" / "docker-compose.local.yml"

CFG = dict(
    REFS=REFS, RUNS=RUNS, USERS=USERS, ON_KAGGLE=ON_KAGGLE, BRANCH=BRANCH,
    PG_PORT=5433, APP_PORT=8080,
    JVM_OPTS="-Xms1g -Xmx2g",                                   # same in docker-compose.local.yml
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

JWT_SECRET = "heartlink-bench-secret-0123456789abcdef"   # must match docker-compose.local.yml
print("ON_KAGGLE =", ON_KAGGLE, "| QUICK =", QUICK, "| REFS =", REFS, "| RUNS =", RUNS, "| USERS =", USERS,
      "| TARGETS =", CFG["TARGETS"], "| RESULTS =", RESULTS_ROOT)

# ## 0. Host

def sh(cmd, check=True, timeout=None):
    r = subprocess.run(cmd, shell=True, text=True, capture_output=True, timeout=timeout)
    if check and r.returncode != 0:
        raise RuntimeError(f"$ {cmd}\n--- stdout ---\n{r.stdout[-3000:]}\n--- stderr ---\n{r.stderr[-3000:]}")
    return r.stdout.strip()

def host_specs():
    lscpu = dict(l.split(":", 1) for l in sh("lscpu", check=False).splitlines() if ":" in l)
    get = lambda k: lscpu.get(k, "?").strip()
    mem = {l.split(":")[0]: int(l.split()[1]) for l in Path("/proc/meminfo").read_text().splitlines()}   # kB
    # a container may get fewer CPUs than the machine shows (cgroup v2 quota)
    quota = Path("/sys/fs/cgroup/cpu.max")
    q = quota.read_text().split() if quota.exists() else ["max"]
    RESULTS_ROOT.mkdir(parents=True, exist_ok=True)
    disk = shutil.disk_usage(RESULTS_ROOT)
    osr = dict(l.split("=", 1) for l in Path("/etc/os-release").read_text().splitlines() if "=" in l)
    return {
        "CPU model": get("Model name"),
        "CPU topology": f"{get('Socket(s)')} socket(s) x {get('Core(s) per socket')} cores x {get('Thread(s) per core')} threads",
        "Logical CPUs": os.cpu_count(),
        "CPU max MHz": get("CPU max MHz"),
        "CPU quota (cgroup)": "none" if q[0] == "max" else f"{int(q[0]) / int(q[1]):g} CPUs",
        "RAM": f"{mem['MemTotal'] / 2**20:.1f} GiB ({mem['MemAvailable'] / 2**20:.1f} GiB available)",
        "Swap": f"{mem['SwapTotal'] / 2**20:.1f} GiB",
        "Disk (results)": f"{disk.free / 2**30:.0f} GiB free of {disk.total / 2**30:.0f} GiB",
        "OS": osr.get("PRETTY_NAME", "?").strip('"'),
        "Kernel": platform.release(),
        "Python": platform.python_version(),
    }

HOST = host_specs()   # section 1 adds tool versions
for k, v in HOST.items(): print(f"{k:20} {v}")

# ## 1. Tools

if ON_KAGGLE:
    PIP = "pip install -q psycopg2-binary pyjwt psutil pandas numpy"
    if subprocess.run(PIP, shell=True, capture_output=True).returncode != 0:      # PEP 668 environments
        sh(PIP + " --break-system-packages", timeout=900)

    # ---- JDK 21 (javac is needed: Maven compiles the app) ----
    def java_major():
        r = subprocess.run("javac -version", shell=True, text=True, capture_output=True)
        m = re.search(r'javac (\d+)', r.stderr + r.stdout)
        return int(m.group(1)) if m else 0
    def use_jdk(home):
        os.environ["JAVA_HOME"] = str(home)
        os.environ["PATH"] = f"{home}/bin:" + os.environ["PATH"]
    if java_major() < 21:
        sh("apt-get update -qq", check=False)
        sh("DEBIAN_FRONTEND=noninteractive apt-get install -y -qq openjdk-21-jdk-headless", check=False, timeout=900)
        for cand in sorted(Path("/usr/lib/jvm").glob("*21*")):
            if (cand / "bin/java").exists(): use_jdk(cand); break
    if java_major() < 21:     # fallback: Temurin 21 tarball
        sh("mkdir -p /opt/jdk21 && curl -fsSL 'https://api.adoptium.net/v3/binary/latest/21/ga/linux/x64/jdk/hotspot/normal/eclipse' | tar -xz -C /opt/jdk21 --strip-components=1", timeout=900)
        use_jdk("/opt/jdk21")
    assert java_major() >= 21, "JDK 21 install failed"

    # ---- PostgreSQL 16 (PGDG repo if the distro has no 16) ----
    def pg_bin():
        c = sorted(Path("/usr/lib/postgresql").glob("*/bin/initdb"), key=lambda p: int(p.parent.parent.name))
        return c[-1].parent if c else None
    def pg_ok(): return pg_bin() is not None and int(pg_bin().parent.name) == 16
    if not pg_ok():
        sh("apt-get update -qq", check=False)
        sh("DEBIAN_FRONTEND=noninteractive apt-get install -y -qq postgresql-16 postgresql-contrib", check=False, timeout=900)
    if not pg_ok():
        sh("DEBIAN_FRONTEND=noninteractive apt-get install -y -qq curl ca-certificates gnupg", check=False)
        sh("install -d /usr/share/postgresql-common/pgdg && curl -fsSL -o /usr/share/postgresql-common/pgdg/apt.postgresql.org.asc https://www.postgresql.org/media/keys/ACCC4CF8.asc", check=False)
        sh('. /etc/os-release && echo "deb [signed-by=/usr/share/postgresql-common/pgdg/apt.postgresql.org.asc] https://apt.postgresql.org/pub/repos/apt ${VERSION_CODENAME}-pgdg main" > /etc/apt/sources.list.d/pgdg.list', check=False)
        sh("apt-get update -qq", check=False)
        sh("DEBIAN_FRONTEND=noninteractive apt-get install -y -qq postgresql-16 postgresql-contrib", check=False, timeout=900)
    assert pg_ok(), "PostgreSQL 16 install failed"
    PGBIN = pg_bin()

    # ---- k6 ----
    if not shutil.which("k6"):
        v = CFG["K6_VERSION"]
        sh(f"curl -fsSL https://github.com/grafana/k6/releases/download/v{v}/k6-v{v}-linux-amd64.tar.gz"
           " | tar -xz -C /usr/local/bin --strip-components=1", timeout=600)

    HOST.update({"Java": sh("java -version 2>&1 | head -1"), "PostgreSQL": sh(f"{PGBIN}/postgres --version"), "k6": sh("k6 version")})
else:
    HOST.update({"Docker": sh("docker --version"), "Docker Compose": sh("docker compose version"),
                 "k6": f"grafana/k6:{CFG['K6_VERSION']} (container)"})
print(" | ".join(f"{k}: {HOST[k]}" for k in ("Java", "PostgreSQL", "Docker", "Docker Compose", "k6") if k in HOST))

# The load generator opens one notification stream per user plus request sockets.
try:
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    resource.setrlimit(resource.RLIMIT_NOFILE, (hard, hard))
except Exception as e:
    print("ulimit:", e)
print("RLIMIT_NOFILE =", resource.getrlimit(resource.RLIMIT_NOFILE))
if ON_KAGGLE:
    # k6 opens loopback connections faster than closed ones leave TIME_WAIT; without this it runs out of local ports
    for kv in ("net.ipv4.ip_local_port_range=1024 65535", "net.ipv4.tcp_tw_reuse=1"):
        k, v = kv.split("=")
        r = subprocess.run(["sysctl", "-w", f"{k}={v}"], text=True, capture_output=True)
        print(kv, "->", "ok" if r.returncode == 0 else "NOT SET: " + (r.stderr or r.stdout).strip())

def git(*args):
    return subprocess.run(["git", "-C", str(REPO_ROOT), *args], text=True, capture_output=True, check=True).stdout.strip()
def resolve(ref):
    # On Kaggle only HL_BRANCH is a local branch; other branches exist only as origin/<ref>.
    for name in (ref, f"origin/{ref}"):
        r = subprocess.run(["git", "-C", str(REPO_ROOT), "rev-parse", "--verify", "-q", f"{name}^{{commit}}"],
                           text=True, capture_output=True)
        if r.returncode == 0:
            return r.stdout.strip()
    raise RuntimeError(f"Unknown ref {ref!r}: push it, or give a commit")
SHAS = {ref: resolve(ref) for ref in REFS}
SCRIPT = REPO_ROOT / "heartlink" / "benchmark" / "simulate_traffic.ts"
print(SHAS, f"| {SCRIPT.name} from", "branch " + BRANCH if ON_KAGGLE else "working tree")

# ## 2. Build and stack

import psutil, urllib.request, psycopg2

if ON_KAGGLE:
    JARS = {}
    for sha in SHAS.values():
        jar = Path(f"/tmp/hl_jars/{sha}.jar")
        if not jar.exists():
            src = Path(f"/tmp/hl_build/{sha}"); shutil.rmtree(src, ignore_errors=True); src.mkdir(parents=True)
            sh(f"git -C {REPO_ROOT} archive --format=tar {sha} heartlink | tar -x -C {src}")
            sh(f"cd {src}/heartlink && chmod +x mvnw && ./mvnw -q -DskipTests package", timeout=2400)
            jar.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy(next((src / "heartlink" / "target").glob("heartlink-*.jar")), jar)
            shutil.rmtree(src, ignore_errors=True)
        JARS[sha] = jar
    print("jars:", {s[:12]: str(j) for s, j in JARS.items()})
else:
    def compose(args, **kw): return sh(f"docker compose -f {COMPOSE} {args}", **kw)
    for sha in SHAS.values():
        image = f"heartlink-bench:{sha}"
        if not sh(f"docker images -q {image}"):
            ctx = Path(f"/tmp/hl_bench/{sha}"); shutil.rmtree(ctx, ignore_errors=True); (ctx / "target").mkdir(parents=True)
            sh(f"git -C {REPO_ROOT} archive --format=tar {sha} heartlink"
               " | docker run --rm -i -v hl-bench-m2:/root/.m2 eclipse-temurin:21-jdk sh -c"
               " 'mkdir /src && tar -x -C /src && cd /src/heartlink && chmod +x mvnw && ./mvnw -q -DskipTests package >&2"
               " && cat $(ls target/heartlink-*.jar | head -1)'"
               f" > {ctx}/target/app.jar", timeout=2400)
            (ctx / "Dockerfile").write_text(git("show", f"{sha}:heartlink/Dockerfile") + "\n")
            sh(f"docker build -q -t {image} {ctx}", timeout=600)
            shutil.rmtree(ctx, ignore_errors=True)
        print("image:", image)

BASE = f"http://127.0.0.1:{CFG['APP_PORT']}"
PGDATA = Path("/tmp/hl_pgdata")
APP_PROC = None

def stop_stack():
    global APP_PROC
    if not ON_KAGGLE:
        compose("down -v --remove-orphans", check=False)
        return
    if APP_PROC is not None and APP_PROC.poll() is None:
        APP_PROC.terminate()
        try: APP_PROC.wait(timeout=30)
        except subprocess.TimeoutExpired: APP_PROC.kill()
    APP_PROC = None
    if (PGDATA / "postmaster.pid").exists():
        sh(f"su postgres -c '{PGBIN}/pg_ctl -D {PGDATA} -m immediate stop'", check=False)
    # leftovers from an earlier kernel run of this notebook
    for cn in psutil.net_connections(kind="inet"):
        if cn.status == "LISTEN" and cn.laddr.port in (CFG["APP_PORT"], CFG["PG_PORT"]) and cn.pid:
            psutil.Process(cn.pid).kill()

def save_logs(work):
    # app.log is written directly on Kaggle; locally both logs come from the containers
    if ON_KAGGLE:
        shutil.copy("/tmp/hl_pg.log", work / "postgres.log")
    else:
        (work / "app.log").write_text(compose("logs --no-color app", check=False))
        (work / "postgres.log").write_text(compose("logs --no-color postgres", check=False))

def start_stack(sha, log):
    # fresh database and app for the given commit; returns (app pid, postgres pid)
    global APP_PROC
    stop_stack()
    if ON_KAGGLE:
        sh("id postgres >/dev/null 2>&1 || useradd -m postgres", check=False)
        sh(f"rm -rf {PGDATA} && mkdir -p {PGDATA} && chown postgres {PGDATA}")
        sh(f"su postgres -c '{PGBIN}/initdb -D {PGDATA} -A trust -E UTF8 --no-locale'")
        sh(f"su postgres -c \"{PGBIN}/pg_ctl -D {PGDATA} -o '-p {CFG['PG_PORT']} -c listen_addresses=127.0.0.1 {CFG['PG_OPTS']}' -l /tmp/hl_pg.log -w start\"", timeout=120)
        sh(f"su postgres -c '{PGBIN}/createdb -h 127.0.0.1 -p {CFG['PG_PORT']} heartlink'")
        pg_pid = int((PGDATA / "postmaster.pid").read_text().splitlines()[0])
        env = dict(os.environ, SPRING_DATASOURCE_URL=f"jdbc:postgresql://127.0.0.1:{CFG['PG_PORT']}/heartlink",
                   SPRING_DATASOURCE_USERNAME="postgres", SPRING_DATASOURCE_PASSWORD="123456",
                   JWT_SECRET=JWT_SECRET, SERVER_PORT=str(CFG["APP_PORT"]))
        APP_PROC = subprocess.Popen(["java", *CFG["JVM_OPTS"].split(), "-jar", str(JARS[sha])], env=env,
                                    stdout=open(log, "w"), stderr=subprocess.STDOUT)
        app_pid = APP_PROC.pid
        alive = lambda: APP_PROC.poll() is None
        log_tail = lambda: Path(log).read_text(errors="replace")[-3500:]
    else:
        os.environ["HL_IMAGE"] = f"heartlink-bench:{sha}"
        compose("up -d --no-build", timeout=300)   # never build the pinned tag from this checkout
        def container_pid(svc): return int(sh("docker inspect -f '{{.State.Pid}}' " + compose(f"ps -q {svc}")))
        app_pid, pg_pid = container_pid("app"), container_pid("postgres")
        alive = lambda: bool(compose("ps -q --status running app", check=False))
        log_tail = lambda: compose("logs --no-color --tail 80 app", check=False)
    need = ("users", "swipes", "matches", "notifications", "messages")
    t0 = time.time()
    while True:
        if not alive():
            raise RuntimeError("App stopped:\n" + log_tail())
        if time.time() - t0 > 240:
            raise RuntimeError("App not ready after 240s:\n" + log_tail())
        try:
            if urllib.request.urlopen(BASE + "/v3/api-docs", timeout=2).status == 200:
                ok = db("select " + ",".join(f"to_regclass('public.{t}') is not null" for t in need), fetch=True)[0]
                if all(ok): break
        except Exception:
            pass
        time.sleep(2)
    db("ALTER SYSTEM SET log_min_duration_statement = 100")   # ms
    db("ALTER SYSTEM SET log_lock_waits = on")
    db("SELECT pg_reload_conf()")
    print(f"App ready after {time.time()-t0:.0f}s (app pid {app_pid}, postgres pid {pg_pid})")
    return app_pid, pg_pid

# ## 3. Helpers and monitor

import jwt
import numpy as np, pandas as pd

def dsn(): return f"host=127.0.0.1 port={CFG['PG_PORT']} dbname=heartlink user=postgres password=123456"

def db(sql, params=None, fetch=False):
    conn = psycopg2.connect(dsn())
    try:
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchall() if fetch else None
    finally:
        conn.close()

def token(uid):
    now = int(time.time())
    return jwt.encode({"sub": str(uid), "iat": now, "exp": now + 6 * 3600}, JWT_SECRET, algorithm="HS256")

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
    stack = (f"Kaggle: PostgreSQL 16 ({CFG['PG_OPTS']}), java {CFG['JVM_OPTS']} -jar; " + sh("java -version 2>&1 | head -1")
             if ON_KAGGLE else COMPOSE.read_text())
    return dict(when=time.strftime("%Y-%m-%d %H:%M:%S"), quick_mode=QUICK, ref=ref, commit=sha, run_id=run_id, cfg=CFG,
                host=HOST, stack=stack, k6_script=SCRIPT.read_text(), postgres=db("select version()", fetch=True)[0][0])

def md_table(df):
    fmt = lambda v: f"{v:.2f}" if isinstance(v, float) else str(v)
    return "\n".join(["| " + " | ".join(map(str, df.columns)) + " |", "|" + "---|" * len(df.columns)]
                     + ["| " + " | ".join(fmt(v) for v in row) + " |" for row in df.itertuples(index=False)])

def med(v): return statistics.median(v)
def cell(v): return f"{med(v):.2f} [{min(v):.2f}–{max(v):.2f}]"
def delta(b, c): return f"{(med(c) - med(b)) / med(b) * 100:+.0f}%" if med(b) else "–"

def comparison():
    by_ref = {ref: [r for r in ALL if r["ref"] == ref] for ref in REFS}
    base = REFS[0]
    out = ["| Group | Metric | " + " | ".join(REFS) + " | " + " | ".join(f"Δ {r}" for r in REFS[1:]) + " |",
           "|---|---" + "|---" * (len(REFS) * 2 - 1) + "|"]
    first = by_ref[base][0]["rows"]
    for g, m in dict.fromkeys(zip(first.group, first.metric)):
        vals = {ref: [float(r["rows"].set_index(["group", "metric"]).value[(g, m)]) for r in by_ref[ref]] for ref in REFS}
        if m == "err_pct" and max(max(v) for v in vals.values()) == 0:
            continue
        out.append(f"| {g} | {m} | " + " | ".join(cell(vals[r]) for r in REFS) + " | "
                   + " | ".join(delta(vals[base], vals[r]) for r in REFS[1:]) + " |")
    out += ["", "| Audit (per run) | " + " | ".join(REFS) + " |", "|---" * (len(REFS) + 1) + "|"]
    for k in dict.fromkeys(k for r in ALL for k in r["audits"].index):
        out.append(f"| {k} | " + " | ".join(str([int(r["audits"][k]) for r in by_ref[ref]]) if k in by_ref[ref][0]["audits"] else "–"
                                            for ref in REFS) + " |")
    return out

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
                ""] + comparison()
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
            save_logs(work)
            stop_stack()
            # one file per run to download from Kaggle; the report stays outside the zip
            shutil.make_archive(str(work), "zip", work.parent, work.name)
            shutil.rmtree(work)
            ALL.append(dict(res, ref=ref, run=i + 1, work=work))
            write_report()
            if res["invalid"]:
                raise RuntimeError(f"Invalid run ({res['invalid']}); stopping. Report: {REPORT_PATH}")
finally:
    stop_stack()
print("\nReport:", REPORT_PATH)
if QUICK: print("!!! QUICK mode: pipeline check only, do not report these numbers.")
