"""Issue #11 metric accounting, 4-tier DB read evaluation, and correctness reconciliation."""

from collections import Counter
import math
import statistics


def _delta(end_map, start_map, key):
    return max(0, int(end_map.get(key, 0)) - int(start_map.get(key, 0)))


def _percentile(values, p):
    if not values:
        return None
    ordered = sorted(float(v) for v in values)
    if len(ordered) == 1:
        return ordered[0]
    rank = (p / 100.0) * (len(ordered) - 1)
    lo = math.floor(rank)
    hi = math.ceil(rank)
    if lo == hi:
        return ordered[lo]
    return ordered[lo] + (ordered[hi] - ordered[lo]) * (rank - lo)


def compute_db_read_tiers(start_snapshot, end_snapshot, *, logical_poll_requests,
                          http_response_bytes, duration_s):
    """Separate logical polls, SQL SELECT executions, rows/bytes read, and physical reads."""
    if duration_s <= 0:
        raise ValueError("duration_s must be positive")
    if logical_poll_requests < 0 or http_response_bytes < 0:
        raise ValueError("request and byte counts must be non-negative")

    start_db = start_snapshot.get("database", {})
    end_db = end_snapshot.get("database", {})
    start_tables = start_snapshot.get("tables", {})
    end_tables = end_snapshot.get("tables", {})
    start_io = start_snapshot.get("io", {})
    end_io = end_snapshot.get("io", {})

    table_scans = {}
    table_rows = {}
    for table in ("users", "matches", "messages"):
        s_tbl = start_tables.get(table, {})
        e_tbl = end_tables.get(table, {})
        idx_scan = _delta(e_tbl, s_tbl, "idx_scan")
        seq_scan = _delta(e_tbl, s_tbl, "seq_scan")
        idx_fetch = _delta(e_tbl, s_tbl, "idx_tup_fetch")
        seq_read = _delta(e_tbl, s_tbl, "seq_tup_read")
        table_scans[table] = idx_scan + seq_scan
        table_rows[table] = idx_fetch + seq_read

    if (start_snapshot.get("pg_stat_statements_available")
            and end_snapshot.get("pg_stat_statements_available")
            and start_snapshot.get("sql_select_calls") is not None
            and end_snapshot.get("sql_select_calls") is not None):
        sql_select_executions = max(0, int(end_snapshot["sql_select_calls"]) - int(start_snapshot["sql_select_calls"]))
        sql_select_source = "pg_stat_statements"
    else:
        sql_select_executions = sum(table_scans.values())
        sql_select_source = "pg_stat_user_tables_scans_proxy"

    physical_blks_read = _delta(end_db, start_db, "blks_read")
    buffer_blks_hit = _delta(end_db, start_db, "blks_hit")
    msg_io_start = start_io.get("messages", {})
    msg_io_end = end_io.get("messages", {})
    messages_physical_blks_read = (
        _delta(msg_io_end, msg_io_start, "heap_blks_read")
        + _delta(msg_io_end, msg_io_start, "idx_blks_read")
    )

    return {
        "duration_s": float(duration_s),
        "tier1_logical_poll_requests": int(logical_poll_requests),
        "tier1_logical_poll_reads_per_s": logical_poll_requests / duration_s,
        "tier2_sql_select_executions": int(sql_select_executions),
        "tier2_sql_select_executions_per_s": sql_select_executions / duration_s,
        "tier2_sql_select_source": sql_select_source,
        "tier2_per_table_scans": table_scans,
        "tier3_messages_rows_read": table_rows["messages"],
        "tier3_messages_rows_read_per_s": table_rows["messages"] / duration_s,
        "tier3_per_table_rows_read": table_rows,
        "tier3_http_response_bytes": int(http_response_bytes),
        "tier3_http_response_bytes_per_s": http_response_bytes / duration_s,
        "tier4_physical_blks_read": physical_blks_read,
        "tier4_physical_blks_read_per_s": physical_blks_read / duration_s,
        "tier4_messages_physical_blks_read": messages_physical_blks_read,
        "tier4_buffer_blks_hit": buffer_blks_hit,
        "xact_commit_delta": _delta(end_db, start_db, "xact_commit"),
        "deadlocks_delta": _delta(end_db, start_db, "deadlocks"),
    }


def evaluate_idle_db_read_target(db_tiers, *, pollers, target_per_1000=100.0):
    """Evaluate <=100 idle DB reads/s per 1,000 chats conservatively across Tier 1 and Tier 2."""
    if pollers <= 0:
        raise ValueError("pollers must be positive")
    scale = 1000.0 / pollers
    logical_per_1000 = db_tiers["tier1_logical_poll_reads_per_s"] * scale
    sql_per_1000 = db_tiers["tier2_sql_select_executions_per_s"] * scale
    passes_logical = logical_per_1000 <= target_per_1000
    passes_sql = sql_per_1000 <= target_per_1000
    return {
        "target_per_1000_chats_per_s": float(target_per_1000),
        "pollers": int(pollers),
        "logical_poll_reads_per_1000_chats_per_s": logical_per_1000,
        "sql_select_executions_per_1000_chats_per_s": sql_per_1000,
        "messages_rows_read_per_1000_chats_per_s": db_tiers["tier3_messages_rows_read_per_s"] * scale,
        "physical_blks_read_per_1000_chats_per_s": db_tiers["tier4_physical_blks_read_per_s"] * scale,
        "passes_logical_poll_target": passes_logical,
        "passes_sql_select_target": passes_sql,
        "passes_conservative_target": passes_logical and passes_sql,
        "unit_ambiguity_disclosed": True,
        "note": (
            "Zero returned message rows or zero physical disk reads do NOT satisfy the idle DB "
            "reads/s target when logical poll queries or SQL SELECT executions exceed 100/s per 1,000 chats."
        ),
    }


def compute_visibility_metrics(visibility_samples_ms, *, target_p95_ms=2000.0):
    """Compute message visibility percentiles against the 2-second p95 target."""
    samples = [float(x) for x in visibility_samples_ms]
    if any(not math.isfinite(x) or x < 0 for x in samples):
        raise ValueError("visibility samples must be finite non-negative milliseconds")
    p50 = _percentile(samples, 50)
    p95 = _percentile(samples, 95)
    p99 = _percentile(samples, 99)
    maximum = max(samples) if samples else None
    return {
        "count": len(samples),
        "p50_ms": p50,
        "p95_ms": p95,
        "p99_ms": p99,
        "max_ms": maximum,
        "target_p95_ms": float(target_p95_ms),
        "passes_visibility_target": (p95 is not None and p95 <= target_p95_ms),
    }


def reconcile_chat_delivery(committed_messages, client_visible_events, *,
                            server_emits=None, client_hints=None):
    """Reconcile durable PostgreSQL messages against SSE emits, hints, and client-visible state."""
    committed_ids = {str(row["message_id"]) for row in committed_messages if row.get("message_id") is not None}
    visible_id_list = [str(row["message_id"]) for row in client_visible_events if row.get("message_id") is not None]
    visible_counts = Counter(visible_id_list)
    unique_visible = set(visible_counts)

    missing = len(committed_ids - unique_visible)
    duplicate_visible = sum(count - 1 for count in visible_counts.values())
    unknown_visible = len(unique_visible - committed_ids)

    emits = list(server_emits or [])
    emit_success = sum(1 for row in emits if row.get("success") is True)
    emit_failures = sum(1 for row in emits if row.get("success") is False)

    hints = list(client_hints or [])
    hint_ids = [str(row["message_id"]) for row in hints if row.get("message_id") is not None]
    hint_counts = Counter(hint_ids)
    duplicate_hints = sum(count - 1 for count in hint_counts.values())

    return {
        "committed_messages": len(committed_ids),
        "client_visible_events": len(visible_id_list),
        "unique_client_visible_messages": len(unique_visible),
        "missing_messages": missing,
        "duplicate_visible_messages": duplicate_visible,
        "unknown_visible_messages": unknown_visible,
        "server_emit_attempts": len(emits),
        "server_emit_success": emit_success,
        "emit_failures": emit_failures,
        "client_hints_received": len(hint_ids),
        "unique_client_hints": len(hint_counts),
        "duplicate_hints_received": duplicate_hints,
        "correctness_passed": (missing == 0 and duplicate_visible == 0 and unknown_visible == 0),
    }


def evaluate_mixed_impact(mixed_p95_ms, control_p95_ms):
    """Compute cross-workload p95 latency change against matched control."""
    if control_p95_ms <= 0:
        raise ValueError("control_p95_ms must be positive")
    delta = float(mixed_p95_ms) - float(control_p95_ms)
    return {
        "mixed_p95_ms": float(mixed_p95_ms),
        "control_p95_ms": float(control_p95_ms),
        "delta_ms": delta,
        "increase_pct": (delta / float(control_p95_ms)) * 100.0,
    }


def summarize_trials(trial_values, *, threshold=None):
    """Summarize independent trials with median/range and 5%-borderline rerun rule."""
    if not trial_values:
        raise ValueError("at least one trial value is required")
    values = [float(v) for v in trial_values]
    median = statistics.median(values)
    lo = min(values)
    hi = max(values)
    borderline = False
    if threshold is not None and threshold > 0:
        within_5pct = abs(median - threshold) / threshold <= 0.05
        range_crosses = lo <= threshold <= hi and lo != hi
        borderline = within_5pct or range_crosses
    return {
        "trials": values,
        "count": len(values),
        "median": median,
        "min": lo,
        "max": hi,
        "threshold": threshold,
        "borderline_rerun_required": borderline,
    }
