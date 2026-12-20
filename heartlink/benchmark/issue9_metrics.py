"""Validation and reconciliation helpers for Issue #9 run bundles."""

from collections import Counter
import re

from issue9_workload import APP_SHA, DRIVER_REFERENCE_SHA, HISTORICAL_NOTEBOOK_SHA


def account_requests(*, scheduled, started, completed, rejected, timed_out, failed,
                     dropped, in_flight, delayed_started=0):
    counts = (scheduled, started, completed, rejected, timed_out, failed, dropped,
              in_flight, delayed_started)
    if any(not isinstance(value, int) or value < 0 for value in counts):
        raise ValueError("request counts must be non-negative integers")
    if started + dropped != scheduled:
        raise ValueError("scheduled arrivals must equal started plus dropped")
    if completed + timed_out + failed + in_flight != started:
        raise ValueError("started requests must reconcile to terminal outcomes and in-flight")
    if rejected > completed:
        raise ValueError("rejected responses must be a subset of completed responses")
    if delayed_started > started:
        raise ValueError("delayed_started cannot exceed started")
    return {
        "scheduled": scheduled,
        "started": started,
        "completed": completed,
        "rejected": rejected,
        "timed_out": timed_out,
        "failed": failed,
        "dropped": dropped,
        "in_flight": in_flight,
        "delayed_started": delayed_started,
        "unstarted_rate": dropped / scheduled if scheduled else 0.0,
        "completed_rate": completed / scheduled if scheduled else 0.0,
        "application_error_timeout_rate": (rejected + timed_out + failed) / started if started else 0.0,
        "end_to_end_failure_rate": (rejected + timed_out + failed + dropped + in_flight) / scheduled
        if scheduled else 0.0,
    }


def validate_metadata(metadata):
    expected = {
        "application_sha": APP_SHA,
        "benchmark_driver_reference_sha": DRIVER_REFERENCE_SHA,
        "notebook_revision": HISTORICAL_NOTEBOOK_SHA,
    }
    for name, value in expected.items():
        if metadata.get(name) != value:
            raise ValueError(f"metadata {name} must match pinned source {value}")
    if not re.fullmatch(r"[0-9a-f]{40}", str(metadata.get("benchmark_driver_sha", ""))):
        raise ValueError("metadata benchmark_driver_sha must be a full commit SHA")
    if not re.fullmatch(r"[0-9a-f]{64}", str(metadata.get("benchmark_driver_source_sha256", ""))):
        raise ValueError("metadata benchmark_driver_source_sha256 must identify the run source tree")
    environment = metadata.get("environment", {})
    if not all(environment.get(key) for key in ("java", "postgresql", "cpu")):
        raise ValueError("metadata requires Java, PostgreSQL, and CPU environment values")
    pool = metadata.get("effective_pool", {})
    if not all(key in pool for key in ("maximum", "minimum_idle", "connection_timeout_ms",
                                      "idle_timeout_ms", "max_lifetime_ms")):
        raise ValueError("metadata requires all effective Hikari pool settings")
    if not pool.get("version") or not pool.get("version_evidence"):
        raise ValueError("metadata requires the resolved HikariCP version and evidence source")
    if not metadata.get("tomcat", {}).get("max_threads"):
        raise ValueError("metadata requires effective Tomcat max_threads")
    workload = metadata.get("workload", {})
    if not all(key in workload for key in ("seed", "warmup_s", "duration_s", "concurrency",
                                           "configured_shares", "actual_shares")):
        raise ValueError("metadata is missing workload, seed, or actual proportion data")
    samplers = metadata.get("samplers", {})
    if samplers.get("pg_activity_ms") != 250 or samplers.get("locks_ms") != 1000 or samplers.get("process_ms") != 1000:
        raise ValueError("metadata sampler intervals must match the approved design")
    return True


def reconcile_notifications(records, emits, receipts):
    record_ids = {str(row["notification_id"]) for row in records
                  if row.get("notification_id") is not None}
    emitted = [row for row in emits if row.get("success") is True and row.get("notification_id") is not None]
    emitted_ids = {str(row["notification_id"]) for row in emitted}
    receipt_ids = [str(row["notification_id"]) for row in receipts
                   if row.get("notification_id") is not None]
    receipt_counts = Counter(receipt_ids)
    unique_received_ids = set(receipt_counts)
    eligible_ids = emitted_ids
    delivered = unique_received_ids & eligible_ids
    return {
        "notification_writes": len(records),
        "events_emitted": len(emitted),
        "emit_attempts": len(emits),
        "emit_failures": sum(row.get("success") is False for row in emits),
        "events_received": len(receipts),
        "unique_received": len(unique_received_ids),
        "duplicate_receipts": sum(count - 1 for count in receipt_counts.values()),
        "unknown_receipts": sum(row.get("notification_id") is not None and
                                 str(row["notification_id"]) not in record_ids
                                 for row in receipts),
        "missing_id_receipts": sum(row.get("notification_id") is None for row in receipts),
        "written_without_emit": len(record_ids - emitted_ids),
        "emitted_without_receipt": len(eligible_ids - delivered),
        "delivery_success_rate": len(delivered) / len(eligible_ids) if eligible_ids else None,
    }
