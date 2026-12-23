# NFR-P4 on the production chat API, local only: database reads of 1,000 open idle chats, and how fast a new message
# becomes visible to the other member, for 2 s polling (baseline) and the chat hint stream (sse).
#
#   python p4_idle_chats.py        needs Docker, aiohttp, psycopg2-binary, pyjwt
#
# HL_REF (default HEAD) is the commit measured, HL_RUNS (default 3) the runs, HL_DURATION (default 60) seconds per level.

import asyncio, json, os, time

import harness
from harness import BASE, db, dsn, sh, token
from issue9_monitor import capture_pg_stat_snapshot
from issue11_chat_driver import run_async_chat_workload
from issue11_metrics import compute_db_read_tiers, evaluate_idle_db_read_target

CHATS, HISTORY, POLL_S, SEND_RATE = 1000, 1000, 2.0, 20.0   # stress.py S7e polls at the same interval
RUNS, DURATION = int(os.environ.get("HL_RUNS", 3)), float(os.environ.get("HL_DURATION", 60))
PG_OPTS = ("-c shared_buffers=512MB -c max_connections=200 -c max_wal_size=4GB"
           " -c shared_preload_libraries=pg_stat_statements")   # counts the SELECTs

def seed():
    db("CREATE EXTENSION IF NOT EXISTS pg_stat_statements")
    db("TRUNCATE users RESTART IDENTITY CASCADE")
    db("""INSERT INTO users(email,password_hash,name,bio,created_at)
          SELECT 'u'||g||'@bench.test', 'x', 'User '||g, 'bio', now() FROM generate_series(1,%s) g""", (2 * CHATS,))
    db("""INSERT INTO matches(user_a_id,user_b_id,status,created_at)
          SELECT g, g+1, 'ACTIVE', now() FROM generate_series(1,%s,2) g""", (2 * CHATS,))
    db("""INSERT INTO messages(match_id,sender_id,content,created_at)
          SELECT m.id, m.user_a_id, 'tin '||g||repeat('x',40), now() FROM generate_series(1,%s) g, matches m""", (HISTORY,))
    db("VACUUM ANALYZE")

def chats():
    rows = db("""SELECT m.id, m.user_a_id, m.user_b_id, (SELECT max(id) FROM messages WHERE match_id = m.id)
                 FROM matches m ORDER BY m.id""", fetch=True)
    return [dict(match_id=m, sender_id=a, recipient_id=b, initial_last_seen_id=last) for m, a, b, last in rows]

def level(strategy, send_rate, run):
    matches, snap = chats(), {}
    plan = dict(strategy=strategy, duration_s=DURATION, warmup_s=10, drain_s=5, poll_interval_s=POLL_S,
                active_send_rate_per_s=send_rate, seed=42 + run)
    r = asyncio.run(run_async_chat_workload(
        base_url=BASE, plan=plan, matches=matches, api="/api/v1",
        tokens={str(u): token(u) for m in matches for u in (m["sender_id"], m["recipient_id"])},
        on_measure_start=lambda: snap.update(start=capture_pg_stat_snapshot(dsn())),
        on_measure_end=lambda: snap.update(end=capture_pg_stat_snapshot(dsn()))))
    s = r["stats"]
    tiers = compute_db_read_tiers(snap["start"], snap["end"], logical_poll_requests=s["poll_requests"],
                                  http_response_bytes=s["poll_response_bytes"], duration_s=DURATION)
    assert tiers["tier2_sql_select_source"] == "pg_stat_statements"
    target = evaluate_idle_db_read_target(tiers, pollers=CHATS)
    row = dict(run=run, strategy=strategy, sends_per_s=send_rate,
               http_reads_per_s=round(target["logical_poll_reads_per_1000_chats_per_s"], 1),
               sql_selects_per_s=round(target["sql_select_executions_per_1000_chats_per_s"], 1),
               streams=s["sse_connections_established"], reconnects=s["sse_reconnects"],
               errors=s["poll_errors"] + s["send_errors"], sent=r["visibility"]["count"],
               missing=r["reconciliation"]["missing_messages"],
               duplicates=r["reconciliation"]["duplicate_visible_messages"],
               visible_p50_ms=r["visibility"]["p50_ms"], visible_p95_ms=r["visibility"]["p95_ms"])
    print(json.dumps(row), flush=True)
    return row

if __name__ == "__main__":
    os.environ["CHAT_DELIVERY_SSE_ENABLED"] = "true"
    harness.setup("")
    sha = harness.resolve(os.environ.get("HL_REF", "HEAD"))
    harness.build([sha])
    work = harness.RESULTS_ROOT / f"{time.strftime('%Y%m%d-%H%M%S')}-p4-{sha[:12]}"
    work.mkdir(parents=True)
    rows = []
    try:
        for run in range(1, RUNS + 1):
            print(f"\n===== run {run}/{RUNS}")
            harness.start_stack(sha, work / f"app-{run}.log", PG_OPTS)
            seed()
            for strategy in ("baseline", "sse"):
                for send_rate in (0.0, SEND_RATE):
                    rows.append(level(strategy, send_rate, run))
            harness.save_logs(work)
    finally:
        harness.stop_stack()
        (work / "p4.json").write_text(json.dumps(dict(commit=sha, chats=CHATS, history=HISTORY, poll_s=POLL_S,
                                                      duration_s=DURATION, host=harness.HOST, rows=rows), indent=2))
    print("Results:", work / "p4.json")
