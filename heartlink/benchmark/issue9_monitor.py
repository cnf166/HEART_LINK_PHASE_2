"""Read-only Issue #9 PostgreSQL and host/process sampler."""

import json
import threading
import time
from collections import Counter
from pathlib import Path

SAMPLER_INTERVALS_MS = {"pg_activity_ms": 250, "locks_ms": 1000, "process_ms": 1000}


def make_sample_record(kind, scheduled_ns, sample_ns, end_ns, *, payload=None,
                       error=None, interval_ns=None):
    missed_deadlines = max(0, (sample_ns - scheduled_ns) // interval_ns) if interval_ns else 0
    record = {"type": kind, "scheduled_monotonic_ns": scheduled_ns,
              "sample_monotonic_ns": sample_ns, "sample_utc_ns": time.time_ns(),
              "query_duration_ns": max(0, end_ns - sample_ns), "error": error,
              "missed_deadline": missed_deadlines > 0,
              "missed_deadlines": missed_deadlines}
    if payload is not None:
        record["payload"] = payload
    return record


class JsonlWriter:
    def __init__(self, path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()

    def write(self, record):
        with self._lock, self.path.open("a", encoding="utf-8") as stream:
            stream.write(json.dumps(record, default=str, separators=(",", ":")) + "\n")


class Issue9Monitor(threading.Thread):
    """Collects database snapshots on a dedicated read-only connection."""

    def __init__(self, dsn, app_pid, postgres_pid, output_path, *, pg_connect=None,
                 process_module=None, activity_interval_ms=250):
        super().__init__(name="issue9-monitor", daemon=True)
        if activity_interval_ms != SAMPLER_INTERVALS_MS["pg_activity_ms"]:
            raise ValueError("approved pg_stat_activity interval is 250 ms")
        self.dsn, self.app_pid, self.postgres_pid = dsn, app_pid, postgres_pid
        self.writer = JsonlWriter(output_path)
        self.pg_connect = pg_connect
        self.process_module = process_module
        self.activity_interval_ns = activity_interval_ms * 1_000_000
        self.stop_event = threading.Event()
        self.errors = Counter()
        self.missed = Counter()
        self._lock_first_seen = {}

    def stop(self):
        self.stop_event.set()
        self.join(timeout=10)

    def _activity(self, cursor, now_ns):
        cursor.execute("""SELECT state, wait_event_type, wait_event, count(*)
                          FROM pg_stat_activity
                          WHERE backend_type = 'client backend' AND pid <> pg_backend_pid()
                          GROUP BY state, wait_event_type, wait_event""")
        groups = cursor.fetchall()
        cursor.execute("""SELECT pid, backend_start, wait_event_type, wait_event
                          FROM pg_stat_activity
                          WHERE backend_type = 'client backend' AND pid <> pg_backend_pid()
                            AND wait_event_type IS NOT NULL""")
        waits = cursor.fetchall()
        active = idle = event_waits = lock_waits = total = 0
        wait_rows = []
        live_lock_keys = set()
        longest_lock_wait_ns = 0
        for state, event_type, event, count in groups:
            total += count
            if state == "active":
                active += count
            elif state == "idle":
                idle += count
            if state == "active" and event_type:
                event_waits += count
            if event_type == "Lock":
                lock_waits += count
        for pid, backend_start, event_type, event in waits:
            row = {"pid": pid, "backend_start": backend_start,
                   "wait_event_type": event_type, "wait_event": event}
            if event_type == "Lock":
                key = (pid, str(backend_start))
                live_lock_keys.add(key)
                first = self._lock_first_seen.setdefault(key, now_ns)
                row["continuous_lock_wait_lower_bound_ms"] = (now_ns - first) / 1e6
                longest_lock_wait_ns = max(longest_lock_wait_ns, now_ns - first)
            wait_rows.append(row)
        self._lock_first_seen = {key: value for key, value in self._lock_first_seen.items()
                                 if key in live_lock_keys}
        return {"total_client_sessions": total, "active_sessions": active,
                "idle_sessions": idle, "active_waiting_on_events": event_waits,
                "lock_wait_sessions": lock_waits, "wait_events": wait_rows,
                "session_groups": [{"state": s, "wait_event_type": et, "wait_event": e,
                                    "count": n} for s, et, e, n in groups],
                "longest_observed_lock_wait_lower_bound_ms": longest_lock_wait_ns / 1e6}

    @staticmethod
    def _lock_details(cursor):
        cursor.execute("""SELECT waiter.pid AS waiting_pid, blocker.pid AS blocker_pid,
                                 waiting_lock.locktype, waiting_lock.mode, waiting_lock.relation,
                                 waiting_lock.page, waiting_lock.tuple
                          FROM pg_stat_activity AS waiter
                          CROSS JOIN LATERAL unnest(pg_blocking_pids(waiter.pid)) AS blocker(pid)
                          LEFT JOIN pg_locks AS waiting_lock
                            ON waiting_lock.pid = waiter.pid AND NOT waiting_lock.granted
                          WHERE waiter.wait_event_type = 'Lock'
                          ORDER BY waiter.pid, blocker.pid""")
        return [{"waiting_pid": r[0], "blocker_pid": r[1], "lock_type": r[2],
                 "lock_mode": r[3], "relation": r[4], "page": r[5], "tuple": r[6]}
                for r in cursor.fetchall()]

    def _connect(self):
        if self.pg_connect:
            connection = self.pg_connect(self.dsn)
        else:
            import psycopg2
            connection = psycopg2.connect(self.dsn, application_name="issue9-readonly-monitor")
        connection.set_session(readonly=True, autocommit=True)
        return connection

    def _resource_sample(self, scheduled_ns, prev):
        if self.process_module is None:
            import psutil
            psutil = psutil
        else:
            psutil = self.process_module
        sample_start_ns = time.monotonic_ns()
        app = psutil.Process(self.app_pid)
        pg = psutil.Process(self.postgres_pid)
        app_cpu = app.cpu_times().user + app.cpu_times().system
        pg_tree = [pg, *pg.children(recursive=True)]
        pg_cpu = 0.0
        pg_rss = 0
        for process in pg_tree:
            try:
                cpu = process.cpu_times()
                pg_cpu += cpu.user + cpu.system
                pg_rss += process.memory_info().rss
            except psutil.Error:
                continue
        app_rss = app.memory_info().rss
        host_memory = psutil.virtual_memory()
        cpu_percent = psutil.cpu_percent(interval=None)
        now = time.monotonic_ns()
        elapsed_s = max((now - prev[0]) / 1e9, 1e-9) if prev else None
        payload = {"app_pid": self.app_pid, "app_cpu_cores": max(0, app_cpu - prev[1]) / elapsed_s if prev else None,
                   "app_rss_bytes": app_rss, "postgres_pid": self.postgres_pid,
                   "postgres_cpu_cores": max(0, pg_cpu - prev[2]) / elapsed_s if prev else None,
                   "postgres_rss_bytes": pg_rss, "host_cpu_percent": cpu_percent,
                   "host_memory_total_bytes": host_memory.total,
                   "host_memory_available_bytes": host_memory.available,
                   "host_memory_percent": host_memory.percent,
                   "cgroup": self._cgroup_metrics()}
        return now, app_cpu, pg_cpu, make_sample_record("process_resources", scheduled_ns,
                                                       sample_start_ns, now,
                                                       payload=payload, interval_ns=1_000_000_000)

    @staticmethod
    def _cgroup_metrics():
        result = {}
        for key, path in (("cpu_max", "/sys/fs/cgroup/cpu.max"),
                          ("cpu_stat", "/sys/fs/cgroup/cpu.stat"),
                          ("memory_current", "/sys/fs/cgroup/memory.current"),
                          ("memory_max", "/sys/fs/cgroup/memory.max"),
                          ("memory_events", "/sys/fs/cgroup/memory.events")):
            try:
                result[key] = Path(path).read_text(encoding="utf-8").strip()
            except OSError:
                result[key] = None
        return result

    def run(self):
        try:
            connection = self._connect()
            try:
                cursor = connection.cursor()
                started_ns = time.monotonic_ns()
                next_activity = started_ns
                next_resource = started_ns
                next_lock = started_ns
                previous_resource = None
                while not self.stop_event.is_set():
                    now = time.monotonic_ns()
                    if now >= next_activity:
                        self._query_sample(cursor, "pg_activity", next_activity,
                                           lambda: self._activity(cursor, time.monotonic_ns()),
                                           self.activity_interval_ns)
                        next_activity = self._next_deadline(next_activity, self.activity_interval_ns,
                                                            time.monotonic_ns())
                    if now >= next_lock:
                        detected_lock_wait = bool(self._lock_first_seen)
                        if detected_lock_wait or now - next_lock < self.activity_interval_ns:
                            self._query_sample(cursor, "postgres_locks", next_lock,
                                               lambda: self._lock_details(cursor), 1_000_000_000)
                        next_lock = self._next_deadline(next_lock, 1_000_000_000, time.monotonic_ns())
                    if now >= next_resource:
                        try:
                            current, app_cpu, pg_cpu, record = self._resource_sample(next_resource, previous_resource)
                            self.writer.write(record)
                            self.missed["process_resources"] += record["missed_deadlines"]
                            previous_resource = (current, app_cpu, pg_cpu)
                        except Exception as error:
                            self._write_error("process_resources", next_resource, error, 1_000_000_000)
                        next_resource = self._next_deadline(next_resource, 1_000_000_000,
                                                            time.monotonic_ns())
                    deadline = min(next_activity, next_lock, next_resource)
                    self.stop_event.wait(max(0, (deadline - time.monotonic_ns()) / 1e9))
                cursor.close()
            finally:
                connection.close()
        except Exception as error:
            self._write_error("monitor_startup", time.monotonic_ns(), error, None)
        self.writer.write({"type": "monitor_summary", "sampled_at_utc_ns": time.time_ns(),
                           "missed_samples": dict(self.missed), "sampler_errors": dict(self.errors),
                           "intervals_ms": SAMPLER_INTERVALS_MS})

    @staticmethod
    def _next_deadline(deadline, interval, now):
        return deadline + (max(1, (now - deadline) // interval + 1) * interval)

    def _query_sample(self, cursor, kind, scheduled_ns, query, interval_ns):
        start = time.monotonic_ns()
        try:
            payload = query()
            end = time.monotonic_ns()
            record = make_sample_record(kind, scheduled_ns, start, end, payload=payload,
                                        interval_ns=interval_ns)
            self.writer.write(record)
            self.missed[kind] += record["missed_deadlines"]
        except Exception as error:
            self._write_error(kind, scheduled_ns, error, interval_ns)

    def _write_error(self, kind, scheduled_ns, error, interval_ns):
        sample_ns = time.monotonic_ns()
        self.errors[kind] += 1
        record = make_sample_record(kind, scheduled_ns, sample_ns, sample_ns,
                                    error=f"{type(error).__name__}: {error}", interval_ns=interval_ns)
        self.writer.write(record)
        self.missed[kind] += record["missed_deadlines"]


def capture_pg_stat_snapshot(dsn, *, pg_connect=None, tables=("users", "matches", "messages")):
    """Capture a read-only PostgreSQL statistics snapshot outside the application Hikari pool."""
    if pg_connect is not None:
        connection = pg_connect(dsn)
    else:
        import psycopg2
        connection = psycopg2.connect(dsn, application_name="issue11-readonly-stats")
    connection.set_session(readonly=True, autocommit=True)
    try:
        cursor = connection.cursor()
        try:
            cursor.execute("""SELECT xact_commit, xact_rollback, blks_read, blks_hit,
                                     tup_returned, tup_fetched, deadlocks
                              FROM pg_stat_database
                              WHERE datname = current_database()""")
            db_row = cursor.fetchone()
            db_stats = {
                "xact_commit": int(db_row[0]),
                "xact_rollback": int(db_row[1]),
                "blks_read": int(db_row[2]),
                "blks_hit": int(db_row[3]),
                "tup_returned": int(db_row[4]),
                "tup_fetched": int(db_row[5]),
                "deadlocks": int(db_row[6]),
            }
            cursor.execute("""SELECT relname, seq_scan, seq_tup_read, idx_scan, idx_tup_fetch
                              FROM pg_stat_user_tables
                              WHERE relname = ANY(%s)""", (list(tables),))
            table_stats = {
                row[0]: {
                    "seq_scan": int(row[1] or 0),
                    "seq_tup_read": int(row[2] or 0),
                    "idx_scan": int(row[3] or 0),
                    "idx_tup_fetch": int(row[4] or 0),
                }
                for row in cursor.fetchall()
            }
            cursor.execute("""SELECT relname, heap_blks_read, heap_blks_hit, idx_blks_read, idx_blks_hit
                              FROM pg_statio_user_tables
                              WHERE relname = ANY(%s)""", (list(tables),))
            io_stats = {
                row[0]: {
                    "heap_blks_read": int(row[1] or 0),
                    "heap_blks_hit": int(row[2] or 0),
                    "idx_blks_read": int(row[3] or 0),
                    "idx_blks_hit": int(row[4] or 0),
                }
                for row in cursor.fetchall()
            }
            pg_stat_statements_available = False
            sql_select_calls = None
            try:
                cursor.execute("""SELECT coalesce(sum(calls), 0)
                                  FROM pg_stat_statements
                                  WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
                                    AND lower(query) LIKE 'select %'""")
                stmt_row = cursor.fetchone()
                if stmt_row is not None:
                    pg_stat_statements_available = True
                    sql_select_calls = int(stmt_row[0] or 0)
            except Exception:
                pg_stat_statements_available = False
                sql_select_calls = None
            return {
                "captured_utc_ns": time.time_ns(),
                "captured_monotonic_ns": time.monotonic_ns(),
                "database": db_stats,
                "tables": table_stats,
                "io": io_stats,
                "pg_stat_statements_available": pg_stat_statements_available,
                "sql_select_calls": sql_select_calls,
            }
        finally:
            cursor.close()
    finally:
        connection.close()
