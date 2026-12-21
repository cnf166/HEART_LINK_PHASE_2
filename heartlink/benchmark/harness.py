# Benchmark harness shared by bench.py (user simulation) and stress.py (scenario stress suite):
# host setup, per-commit build, the app + PostgreSQL stack, database access and report tables.
#
# - Local: app and PostgreSQL run in Docker (`docker-compose.local.yml`, CPUs 0-3) from an image built per commit.
# - Kaggle: no Docker; JDK 21 and PostgreSQL 16 are installed and run directly, from a jar built per commit.

import os, re, json, uuid, shutil, subprocess, time, platform, resource, statistics, urllib.request, urllib.error
from pathlib import Path

ON_KAGGLE = Path("/kaggle/working").exists()
REPO_ROOT = Path(__file__).resolve().parents[2]
RESULTS_ROOT = Path("/kaggle/working/results") if ON_KAGGLE else REPO_ROOT / "heartlink" / "benchmark" / "results"
COMPOSE = REPO_ROOT / "heartlink" / "docker-compose.local.yml"
PG_PORT, APP_PORT = 5433, 8080
BASE = f"http://127.0.0.1:{APP_PORT}"
JVM_OPTS = "-Xms1g -Xmx2g"   # same in docker-compose.local.yml
JWT_SECRET = "heartlink-bench-secret-0123456789abcdef"   # must match docker-compose.local.yml
PGDATA = Path("/tmp/hl_pgdata")
HOST = {}   # host specs and tool versions, filled by setup()

# ## Host and tools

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

def setup(pip, k6_version=None):
    # records the host; on Kaggle installs `pip` packages, JDK 21, PostgreSQL 16 and, with k6_version, k6
    global PGBIN
    HOST.update(host_specs())
    for k, v in HOST.items(): print(f"{k:20} {v}")
    if ON_KAGGLE:
        if subprocess.run(pip, shell=True, capture_output=True).returncode != 0:      # PEP 668 environments
            sh(pip + " --break-system-packages", timeout=900)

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
        if k6_version and not shutil.which("k6"):
            sh(f"curl -fsSL https://github.com/grafana/k6/releases/download/v{k6_version}/k6-v{k6_version}-linux-amd64.tar.gz"
               " | tar -xz -C /usr/local/bin --strip-components=1", timeout=600)

        HOST.update({"Java": sh("java -version 2>&1 | head -1"), "PostgreSQL": sh(f"{PGBIN}/postgres --version")})
        if k6_version: HOST["k6"] = sh("k6 version")
    else:
        HOST.update({"Docker": sh("docker --version"), "Docker Compose": sh("docker compose version")})
        if k6_version: HOST["k6"] = f"grafana/k6:{k6_version} (container)"
    print(" | ".join(f"{k}: {HOST[k]}" for k in ("Java", "PostgreSQL", "Docker", "Docker Compose", "k6") if k in HOST))

    # load generators open many sockets (notification streams, request connections)
    try:
        soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        resource.setrlimit(resource.RLIMIT_NOFILE, (hard, hard))
    except Exception as e:
        print("ulimit:", e)
    print("RLIMIT_NOFILE =", resource.getrlimit(resource.RLIMIT_NOFILE))

# ## Commits and build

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

JARS = {}   # Kaggle: commit -> jar

def compose(args, **kw): return sh(f"docker compose -f {COMPOSE} {args}", **kw)

def build(shas):
    # Kaggle: one jar per commit; local: one image `heartlink-bench:<sha>` per commit. Both are reused across executions.
    for sha in shas:
        if ON_KAGGLE:
            jar = Path(f"/tmp/hl_jars/{sha}.jar")
            if not jar.exists():
                src = Path(f"/tmp/hl_build/{sha}"); shutil.rmtree(src, ignore_errors=True); src.mkdir(parents=True)
                sh(f"git -C {REPO_ROOT} archive --format=tar {sha} heartlink | tar -x -C {src}")
                sh(f"cd {src}/heartlink && chmod +x mvnw && ./mvnw -q -DskipTests package", timeout=2400)
                jar.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy(next((src / "heartlink" / "target").glob("heartlink-*.jar")), jar)
                shutil.rmtree(src, ignore_errors=True)
            JARS[sha] = jar
            print("jar:", jar)
        else:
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

# ## Stack

APP_PROC = None   # Kaggle: the app process
APP_LOG = None    # where the running app's output goes (locally written from the container logs)

def stop_stack():
    if not ON_KAGGLE:
        compose("down -v --remove-orphans", check=False)
        return
    import psutil
    _stop_app()
    if (PGDATA / "postmaster.pid").exists():
        sh(f"su postgres -c '{PGBIN}/pg_ctl -D {PGDATA} -m immediate stop'", check=False)
    # leftovers from an earlier kernel run of the notebook
    for cn in psutil.net_connections(kind="inet"):
        if cn.status == "LISTEN" and cn.laddr.port in (APP_PORT, PG_PORT) and cn.pid:
            psutil.Process(cn.pid).kill()

def _stop_app():
    global APP_PROC
    if APP_PROC is not None and APP_PROC.poll() is None:
        APP_PROC.terminate()
        try: APP_PROC.wait(timeout=30)
        except subprocess.TimeoutExpired: APP_PROC.kill()
    APP_PROC = None

def save_logs(work):
    # the app log goes to the path given to start_stack/restart_app; PostgreSQL's to work/postgres.log
    if ON_KAGGLE:
        shutil.copy("/tmp/hl_pg.log", work / "postgres.log")
    else:
        Path(APP_LOG).write_text(compose("logs --no-color app", check=False))
        (work / "postgres.log").write_text(compose("logs --no-color postgres", check=False))

def _start_app(sha, log, rate_limit):
    # returns the app pid once the API answers and the schema exists
    global APP_PROC, APP_LOG
    APP_LOG = log
    if ON_KAGGLE:
        env = dict(os.environ, SPRING_DATASOURCE_URL=f"jdbc:postgresql://127.0.0.1:{PG_PORT}/heartlink",
                   SPRING_DATASOURCE_USERNAME="postgres", SPRING_DATASOURCE_PASSWORD="123456",
                   JWT_SECRET=JWT_SECRET, SERVER_PORT=str(APP_PORT), RATE_LIMIT_ENABLED=str(rate_limit).lower())
        APP_PROC = subprocess.Popen(["java", *JVM_OPTS.split(), "-jar", str(JARS[sha])], env=env,
                                    stdout=open(log, "w"), stderr=subprocess.STDOUT)
        app_pid = APP_PROC.pid
        alive = lambda: APP_PROC.poll() is None
        log_tail = lambda: Path(log).read_text(errors="replace")[-3500:]
    else:
        os.environ["RATE_LIMIT_ENABLED"] = str(rate_limit).lower()
        compose("up -d --no-build --no-deps --force-recreate app", timeout=300)
        app_pid = int(sh("docker inspect -f '{{.State.Pid}}' " + compose("ps -q app")))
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
    print(f"App ready after {time.time()-t0:.0f}s (pid {app_pid}, rate limiter {'on' if rate_limit else 'off'})")
    return app_pid

def start_stack(sha, log, pg_opts, rate_limit=True):
    # fresh database and app for the given commit; returns (app pid, postgres pid)
    stop_stack()
    if ON_KAGGLE:
        sh("id postgres >/dev/null 2>&1 || useradd -m postgres", check=False)
        sh(f"rm -rf {PGDATA} && mkdir -p {PGDATA} && chown postgres {PGDATA}")
        sh(f"su postgres -c '{PGBIN}/initdb -D {PGDATA} -A trust -E UTF8 --no-locale'")
        sh(f"su postgres -c \"{PGBIN}/pg_ctl -D {PGDATA} -o '-p {PG_PORT} -c listen_addresses=127.0.0.1 {pg_opts}' -l /tmp/hl_pg.log -w start\"", timeout=120)
        sh(f"su postgres -c '{PGBIN}/createdb -h 127.0.0.1 -p {PG_PORT} heartlink'")
        pg_pid = int((PGDATA / "postmaster.pid").read_text().splitlines()[0])
    else:
        os.environ["HL_IMAGE"], os.environ["HL_PG_OPTS"] = f"heartlink-bench:{sha}", pg_opts
        compose("up -d --no-build --wait postgres", timeout=300)   # never build the pinned tag from this checkout
        pg_pid = int(sh("docker inspect -f '{{.State.Pid}}' " + compose("ps -q postgres")))
    app_pid = _start_app(sha, log, rate_limit)
    print(f"Stack up (app pid {app_pid}, postgres pid {pg_pid})")
    return app_pid, pg_pid

def restart_app(sha, log, rate_limit):
    # new app process on the same database, e.g. to switch the rate limiter; returns the app pid
    if ON_KAGGLE:
        _stop_app()
    else:
        Path(APP_LOG).write_text(compose("logs --no-color app", check=False))   # the old container's log is lost on recreate
    return _start_app(sha, log, rate_limit)

def stack_info(pg_opts):
    return (f"Kaggle: PostgreSQL 16 ({pg_opts}), java {JVM_OPTS} -jar; " + sh("java -version 2>&1 | head -1")
            if ON_KAGGLE else f"HL_PG_OPTS={pg_opts}\n" + COMPOSE.read_text())

# ## Database and auth

def dsn(): return f"host=127.0.0.1 port={PG_PORT} dbname=heartlink user=postgres password=123456"

def db(sql, params=None, fetch=False):
    import psycopg2
    conn = psycopg2.connect(dsn())
    try:
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchall() if fetch else None
    finally:
        conn.close()

def token(uid):
    # self-signed with the app's secret, so measured requests skip login (BCrypt)
    import jwt
    now = int(time.time())
    return jwt.encode({"sub": str(uid), "iat": now, "exp": now + 6 * 3600}, JWT_SECRET, algorithm="HS256")

def int_chat_keys():
    """Whether the running app takes chat idempotency keys as 32-bit integers (#36) rather than UUIDs (#15)."""
    # no such match: a key the app can parse gets past the body to 401/404, a UUID-only app answers 400
    req = urllib.request.Request(BASE + "/api/v1/matches/9223372036854775807/messages", method="POST",
                                 data=json.dumps({"content": "probe", "idempotency_key": 1}).encode(),
                                 headers={"Content-Type": "application/json", "Authorization": "Bearer " + token(1)})
    try:
        urllib.request.urlopen(req, timeout=10)
        return True
    except urllib.error.HTTPError as e:
        return e.code != 400

def chat_key(int_keys):
    """A new chat idempotency key in the format the app takes."""
    return int.from_bytes(os.urandom(4), "big", signed=True) if int_keys else str(uuid.uuid4())

# ## Report tables

def md_table(df):
    fmt = lambda v: f"{v:.2f}" if isinstance(v, float) else str(v)
    return "\n".join(["| " + " | ".join(map(str, df.columns)) + " |", "|" + "---|" * len(df.columns)]
                     + ["| " + " | ".join(fmt(v) for v in row) + " |" for row in df.itertuples(index=False)])

def med(v): return statistics.median(v)
def cell(v): return f"{med(v):.2f} [{min(v):.2f}–{max(v):.2f}]"
def delta(b, c): return f"{(med(c) - med(b)) / med(b) * 100:+.0f}%" if med(b) else "–"

def comparison(runs, refs):
    # markdown lines: median [min–max] per commit and Δ against refs[0] for every (group, metric) in the runs' `rows`,
    # then the per-run `audits` counts
    by_ref = {ref: [r for r in runs if r["ref"] == ref] for ref in refs}
    base = refs[0]
    out = ["| Group | Metric | " + " | ".join(refs) + " | " + " | ".join(f"Δ {r}" for r in refs[1:]) + " |",
           "|---|---" + "|---" * (len(refs) * 2 - 1) + "|"]
    first = by_ref[base][0]["rows"]
    for g, m in dict.fromkeys(zip(first.group, first.metric)):
        # a group missing from a run (e.g. a tag no request hit) counts as NaN instead of failing the report
        vals = {ref: [float(r["rows"].set_index(["group", "metric"]).value.get((g, m), float("nan"))) for r in by_ref[ref]] for ref in refs}
        if m == "err_pct" and max(max(v) for v in vals.values()) == 0:
            continue
        out.append(f"| {g} | {m} | " + " | ".join(cell(vals[r]) for r in refs) + " | "
                   + " | ".join(delta(vals[base], vals[r]) for r in refs[1:]) + " |")
    out += ["", "| Audit (per run) | " + " | ".join(refs) + " |", "|---" * (len(refs) + 1) + "|"]
    for k in dict.fromkeys(k for r in runs for k in r["audits"].index):
        out.append(f"| {k} | " + " | ".join(str([int(r["audits"][k]) for r in by_ref[ref]]) if k in by_ref[ref][0]["audits"] else "–"
                                            for ref in refs) + " |")
    return out
