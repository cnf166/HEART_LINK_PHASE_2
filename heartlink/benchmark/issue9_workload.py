"""Pure Issue #9 workload planning; safe to import without Kaggle or k6."""

import argparse
import json
import math
import re
import statistics
from pathlib import Path

APP_SHA = "04417353469a4a4f837cbcb948d962204be9c972"
HISTORICAL_NOTEBOOK_SHA = "1080aea8722c4a0d8efeedb9fc90ac4e31c73f6d"
DRIVER_REFERENCE_SHA = "fab1f5ea1b6f0833811de35a1b8594f7e3726702"
CHAT_SHARES = (0.10, 0.25, 0.50)
CONCURRENCY_ANCHORS = (8, 32, 64)
OPERATIONS = ("recommendations", "swipes", "matches", "chat_reads", "message_sends")
S6_OPERATIONS = OPERATIONS[:3]


def _anchor_profile(anchor):
    if anchor.get("application_sha") != APP_SHA:
        raise ValueError("anchor application_sha must match the pinned application SHA")
    if anchor.get("notebook_revision") != HISTORICAL_NOTEBOOK_SHA:
        raise ValueError("anchor notebook_revision must match the historical S6 notebook SHA")
    if anchor.get("concurrency") not in CONCURRENCY_ANCHORS:
        raise ValueError("unsupported S6 concurrency anchor")
    trials = anchor.get("trial_rates")
    if not isinstance(trials, list) or len(trials) < 3:
        raise ValueError("anchor requires at least three independent per-operation trial rates")
    provenance = anchor.get("trial_provenance")
    if not isinstance(provenance, list) or len(provenance) != len(trials):
        raise ValueError("anchor requires provenance for every raw S6 trial")
    trial_ids = [row.get("trial_id") for row in provenance]
    if any(not value for value in trial_ids) or len(set(trial_ids)) != len(trial_ids):
        raise ValueError("anchor trial IDs must be present and unique")
    for row in provenance:
        if not isinstance(row.get("duration_s"), (int, float)) or row["duration_s"] <= 0:
            raise ValueError("anchor provenance requires the measured duration for each trial")
        if not re.fullmatch(r"[0-9a-f]{64}", str(row.get("raw_bundle_sha256", ""))):
            raise ValueError("anchor provenance requires a SHA-256 for each raw bundle")
    for trial, row in zip(trials, provenance):
        counts = row.get("operation_counts")
        if not isinstance(counts, dict):
            raise ValueError("anchor provenance must retain the counts derived from each raw bundle")
        for operation in S6_OPERATIONS:
            expected_rate = counts.get(operation, 0) / row["duration_s"]
            if not math.isclose(trial.get(operation, 0), expected_rate, rel_tol=1e-12):
                raise ValueError(f"anchor rate for {operation} does not match its raw bundle count and duration")
    medians = {}
    for operation in S6_OPERATIONS:
        values = [trial.get(operation) for trial in trials]
        if any(not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0 for value in values):
            raise ValueError(f"anchor requires positive finite rates for {operation}")
        medians[operation] = statistics.median(values)
    total = sum(medians.values())
    if total <= 0:
        raise ValueError("anchor total operation rate must be positive")
    return {name: rate / total for name, rate in medians.items()}, medians


def build_anchor_document(concurrency, trials, *, application_sha=APP_SHA,
                          notebook_revision=HISTORICAL_NOTEBOOK_SHA):
    """Build an anchor from raw per-operation counts and immutable bundle hashes."""
    if concurrency not in CONCURRENCY_ANCHORS:
        raise ValueError(f"concurrency must be one of {CONCURRENCY_ANCHORS}")
    if application_sha != APP_SHA or notebook_revision != HISTORICAL_NOTEBOOK_SHA:
        raise ValueError("anchor sources must match the pinned application and historical notebook")
    if len(trials) != 3:
        raise ValueError("exactly three independent S6 trial bundles are required per anchor")
    trial_rates, provenance = [], []
    for trial in trials:
        trial_id = trial.get("trial_id")
        duration = trial.get("duration_s")
        counts = trial.get("operation_counts")
        raw_hash = trial.get("raw_bundle_sha256")
        if not trial_id or not isinstance(duration, (int, float)) or duration <= 0:
            raise ValueError("each raw S6 trial requires an ID and positive measurement duration")
        if not isinstance(raw_hash, str) or len(raw_hash) != 64:
            raise ValueError("each raw S6 trial requires a SHA-256 bundle hash")
        if not isinstance(counts, dict) or any(
                not isinstance(counts.get(operation), int) or counts[operation] <= 0 for operation in S6_OPERATIONS):
            raise ValueError("each raw S6 trial requires positive HTTP counts for recommendations, swipes, and matches")
        trial_rates.append({operation: counts[operation] / duration for operation in S6_OPERATIONS})
        provenance.append({"trial_id": trial_id, "duration_s": duration,
                           "operation_counts": {operation: counts[operation] for operation in S6_OPERATIONS},
                           "raw_bundle_sha256": raw_hash})
    return {"application_sha": application_sha, "notebook_revision": notebook_revision,
            "concurrency": concurrency, "trial_rates": trial_rates,
            "trial_provenance": provenance,
            "operation_share_method": "median per-operation HTTP rates from unchanged historical S6 runs"}


def _apportion(total, weights):
    exact = {name: total * weight for name, weight in weights.items()}
    counts = {name: math.floor(value) for name, value in exact.items()}
    remainder = total - sum(counts.values())
    order = sorted(weights, key=lambda name: (-(exact[name] - counts[name]), name))
    for name in order[:remainder]:
        counts[name] += 1
    return counts


def build_plan(anchor, chat_share, duration_s, *, total_operations=None, seed=42,
               warmup_s=60, mode="mixed", operation=None):
    """Build a count-exact control, mixed, or isolated plan from verified S6 rates."""
    profile, anchor_medians = _anchor_profile(anchor)
    if chat_share not in (0, *CHAT_SHARES):
        raise ValueError(f"chat_share must be one of {CHAT_SHARES} or zero for control")
    if not isinstance(duration_s, (int, float)) or duration_s <= 0:
        raise ValueError("duration_s must be positive")
    if not isinstance(warmup_s, (int, float)) or warmup_s < 0:
        raise ValueError("warmup_s must be non-negative")
    anchor_total_rate = sum(anchor_medians.values())
    anchor_expected_operations = anchor_total_rate * duration_s
    if total_operations is None:
        total_operations = max(100, int(math.floor(anchor_expected_operations / 100 + 0.5)) * 100)
    if not isinstance(total_operations, int) or total_operations <= 0 or total_operations % 100:
        raise ValueError("total_operations must be a positive integer divisible by 100")
    if mode not in ("control", "mixed", "isolated"):
        raise ValueError("mode must be control, mixed, or isolated")
    if mode == "control" and chat_share != 0:
        raise ValueError("control workload has no chat operations")
    if mode == "isolated" and operation not in OPERATIONS:
        raise ValueError(f"isolated operation must be one of {OPERATIONS}")
    if mode != "isolated" and operation is not None:
        raise ValueError("operation is only valid for isolated mode")

    if mode == "control":
        shares = {name: profile[name] for name in S6_OPERATIONS}
        shares.update(chat_reads=0.0, message_sends=0.0)
    else:
        shares = {name: (1 - chat_share) * profile[name] for name in S6_OPERATIONS}
        shares.update(chat_reads=chat_share * 0.8, message_sends=chat_share * 0.2)

    # Chat percentages and the 80/20 split remain exact because N is divisible by 100.
    counts = _apportion(total_operations, shares)
    counts = {name: counts.get(name, 0) for name in OPERATIONS}
    if mode == "isolated":
        counts = {name: counts[name] if name == operation else 0 for name in OPERATIONS}
        shares = {name: (1.0 if name == operation else 0.0) for name in OPERATIONS}
    actual_total = sum(counts.values())
    actual_shares = {name: counts[name] / actual_total for name in OPERATIONS}
    warmup_total = (max(100, int(math.floor(anchor_total_rate * warmup_s / 100 + 0.5)) * 100)
                    if warmup_s else 0)
    warmup_counts = _apportion(warmup_total, shares) if warmup_total else dict.fromkeys(OPERATIONS, 0)
    if mode == "isolated":
        warmup_counts = {name: warmup_counts[name] if name == operation else 0 for name in OPERATIONS}
    return {
        "application_sha": APP_SHA,
        "benchmark_driver_reference_sha": DRIVER_REFERENCE_SHA,
        "notebook_revision": HISTORICAL_NOTEBOOK_SHA,
        "concurrency": anchor["concurrency"],
        "mode": mode,
        "operation": operation,
        "chat_share": chat_share,
        "chat_read_send_split": {"chat_reads": 0.8, "message_sends": 0.2},
        "seed": seed,
        "warmup_s": warmup_s,
        "duration_s": duration_s,
        "mixed_total_operations": total_operations,
        "anchor_total_rate_per_second": anchor_total_rate,
        "anchor_expected_operations": anchor_expected_operations,
        "planned_mixed_total_rate_per_second": total_operations / duration_s,
        "planned_total_rate_delta_pct": (total_operations / duration_s - anchor_total_rate) / anchor_total_rate * 100,
        "scheduled_operations": actual_total,
        "warmup_total_operations": sum(warmup_counts.values()),
        "warmup_counts": warmup_counts,
        "anchor_trial_rates": anchor["trial_rates"],
        "anchor_median_rates": anchor_medians,
        "configured_shares": shares,
        "actual_shares": actual_shares,
        "planned_counts": counts,
        "target_rates": {name: counts[name] / duration_s for name in OPERATIONS},
        "s6_parameters": {"recommendations_per_session": 1,
                           "maximum_swipe_requests_per_session": 5,
                           "matches_request_probability": 0.2, "like_probability": 0.4,
                           "operation_shares_source": "median observed per-operation S6 rates"},
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("anchor", type=Path, help="JSON containing pinned S6 trial_rates")
    parser.add_argument("output", type=Path)
    parser.add_argument("--chat-share", type=float, default=0.0)
    parser.add_argument("--duration", type=float, required=True)
    parser.add_argument("--warmup", type=float, default=60)
    parser.add_argument("--operations", type=int)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--mode", choices=("control", "mixed", "isolated"), default="control")
    parser.add_argument("--operation", choices=OPERATIONS)
    args = parser.parse_args()
    anchor = json.loads(args.anchor.read_text(encoding="utf-8"))
    plan = build_plan(anchor, args.chat_share, args.duration, total_operations=args.operations,
                      seed=args.seed, warmup_s=args.warmup, mode=args.mode,
                      operation=args.operation)
    args.output.write_text(json.dumps(plan, indent=2, sort_keys=True) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
