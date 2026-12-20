"""Pure Issue #11 chat delivery workload planning, extending Issue #9 anchor provenance."""

import re

from issue9_workload import (
    DRIVER_REFERENCE_SHA,
    HISTORICAL_NOTEBOOK_SHA,
    build_plan as build_issue9_plan,
)

STRATEGIES = ("baseline", "cursor", "sse")
STRATEGY_EXPERIMENT_MODES = {
    "baseline": "disabled",
    "cursor": "cursor",
    "sse": "sse",
}
RUN_FAMILIES = ("isolated_idle", "isolated_active", "mixed", "reconnect_churn")

# Inherited from pinned historical S7 notebook (1080aea8); history sizes remain provisional
# until confirmed by the team before final experiment execution.
S7_HIST = (0, 1000, 10000)
S7_POLLERS = (200, 1000)
S7_POLL_S = 2.0
MIXED_S6_ANCHOR_CONCURRENCY = 32
RECONNECT_HIST = (1000, 10000)
DEFAULT_USERS = 50_000
DEFAULT_ACTIVE_SEND_RATE = 20.0
DEFAULT_MESSAGE_PAYLOAD_BYTES = 50


def _validate_sha(value, label):
    if not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{40}", value):
        raise ValueError(f"{label} must be a full 40-character lowercase git commit SHA")


def build_issue11_plan(
    *,
    strategy,
    run_family,
    pollers,
    history_size,
    application_sha,
    duration_s=60,
    warmup_s=10,
    drain_s=10,
    seed=42,
    poll_interval_s=S7_POLL_S,
    active_send_rate_per_s=DEFAULT_ACTIVE_SEND_RATE,
    reconnect_churn_fraction=0.10,
    reconnect_interval_s=10.0,
    s6_anchor=None,
    trial_index=1,
    total_users=DEFAULT_USERS,
):
    """Build a deterministic Issue #11 plan with identical fixtures across strategies."""
    if strategy not in STRATEGIES:
        raise ValueError(f"strategy must be one of {STRATEGIES}")
    if run_family not in RUN_FAMILIES:
        raise ValueError(f"run_family must be one of {RUN_FAMILIES}")
    if pollers not in S7_POLLERS:
        raise ValueError(f"pollers must be one of {S7_POLLERS}")
    if history_size not in S7_HIST:
        raise ValueError(f"history_size must be one of {S7_HIST}")
    if run_family == "reconnect_churn" and strategy != "sse":
        raise ValueError("reconnect_churn applies only to the sse strategy")
    _validate_sha(application_sha, "application_sha")
    if not isinstance(duration_s, (int, float)) or duration_s <= 0:
        raise ValueError("duration_s must be positive")
    if not isinstance(warmup_s, (int, float)) or warmup_s < 0:
        raise ValueError("warmup_s must be non-negative")
    if not isinstance(drain_s, (int, float)) or drain_s < 0:
        raise ValueError("drain_s must be non-negative")
    if not isinstance(poll_interval_s, (int, float)) or poll_interval_s <= 0:
        raise ValueError("poll_interval_s must be positive")
    if total_users < 2 * pollers:
        raise ValueError("total_users must accommodate distinct user pairs for all active chats")

    effective_send_rate = 0.0 if run_family == "isolated_idle" else float(active_send_rate_per_s)
    if run_family != "isolated_idle" and effective_send_rate <= 0:
        raise ValueError("active/mixed/reconnect runs require a positive active_send_rate_per_s")

    s6_background_plan = None
    if run_family == "mixed":
        if s6_anchor is None:
            raise ValueError("mixed run_family requires a verified Issue #9 S6 C=32 anchor")
        if s6_anchor.get("concurrency") != MIXED_S6_ANCHOR_CONCURRENCY:
            raise ValueError(f"Issue #11 mixed runs anchor on S6 concurrency {MIXED_S6_ANCHOR_CONCURRENCY}")
        s6_background_plan = build_issue9_plan(
            s6_anchor,
            0,
            duration_s,
            seed=seed,
            warmup_s=warmup_s,
            mode="control",
        )

    reconnect_config = None
    if run_family == "reconnect_churn":
        if not (0.0 < reconnect_churn_fraction <= 1.0) or reconnect_interval_s <= 0:
            raise ValueError("reconnect_churn requires valid churn fraction in (0, 1] and interval > 0")
        reconnect_config = {
            "churn_fraction": float(reconnect_churn_fraction),
            "interval_s": float(reconnect_interval_s),
        }

    return {
        "experiment": "issue-11-chat-delivery",
        "strategy": strategy,
        "chat_experiment_mode": STRATEGY_EXPERIMENT_MODES[strategy],
        "run_family": run_family,
        "trial_index": trial_index,
        "application_sha": application_sha,
        "benchmark_driver_reference_sha": DRIVER_REFERENCE_SHA,
        "notebook_revision": HISTORICAL_NOTEBOOK_SHA,
        "pollers": pollers,
        "poll_interval_s": float(poll_interval_s),
        "history_size": history_size,
        "history_sizes_provenance": {
            "values": list(S7_HIST),
            "source": f"inherited from pinned historical S7 notebook {HISTORICAL_NOTEBOOK_SHA} (S7c_list_history)",
            "provisional": True,
            "requires_team_confirmation": True,
        },
        "active_send_rate_per_s": effective_send_rate,
        "seed": seed,
        "warmup_s": warmup_s,
        "duration_s": duration_s,
        "drain_s": drain_s,
        "fixtures": {
            "total_users": total_users,
            "active_matches": pollers,
            "messages_per_match": history_size,
            "message_payload_bytes": DEFAULT_MESSAGE_PAYLOAD_BYTES,
            "jvm_opts": "-Xms1g -Xmx2g",
            "pg_opts": "-c shared_buffers=512MB -c max_connections=200",
            "db_admission_enabled": False,
        },
        "s6_background_plan": s6_background_plan,
        "reconnect_churn": reconnect_config,
        "targets": {
            "message_visibility_p95_ms": 2000.0,
            "idle_db_reads_per_1000_chats_per_s": 100.0,
            "missing_client_visible_messages": 0,
            "duplicate_client_visible_messages": 0,
            "max_error_timeout_rate": 0.001,
        },
    }


def build_issue11_matrix(
    *,
    s6_anchor,
    application_sha,
    trials=3,
    duration_s=60,
    warmup_s=10,
    drain_s=10,
    seed=42,
):
    """Enumerate all Issue #11 experimental matrix trials without executing them."""
    if not isinstance(trials, int) or trials < 1:
        raise ValueError("trials must be a positive integer")
    planned = []
    counts = {family: 0 for family in RUN_FAMILIES}
    for family in ("isolated_idle", "isolated_active", "mixed"):
        for strategy in STRATEGIES:
            for pollers in S7_POLLERS:
                for history_size in S7_HIST:
                    for trial in range(1, trials + 1):
                        planned.append(build_issue11_plan(
                            strategy=strategy,
                            run_family=family,
                            pollers=pollers,
                            history_size=history_size,
                            application_sha=application_sha,
                            duration_s=duration_s,
                            warmup_s=warmup_s,
                            drain_s=drain_s,
                            seed=seed,
                            s6_anchor=s6_anchor if family == "mixed" else None,
                            trial_index=trial,
                        ))
                        counts[family] += 1
    for pollers in S7_POLLERS:
        for history_size in RECONNECT_HIST:
            for trial in range(1, trials + 1):
                planned.append(build_issue11_plan(
                    strategy="sse",
                    run_family="reconnect_churn",
                    pollers=pollers,
                    history_size=history_size,
                    application_sha=application_sha,
                    duration_s=duration_s,
                    warmup_s=warmup_s,
                    drain_s=drain_s,
                    seed=seed,
                    trial_index=trial,
                ))
                counts["reconnect_churn"] += 1
    return {
        "experiment": "issue-11-chat-delivery",
        "trials": planned,
        "summary": {"total_trials": len(planned), "by_family": counts},
    }
