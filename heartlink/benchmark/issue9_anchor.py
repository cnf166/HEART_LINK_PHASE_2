"""Create a provenance-checked S6 rate anchor from historical raw bundles."""

import argparse
import csv
import gzip
import hashlib
import io
import json
import zipfile
from pathlib import Path

from issue9_workload import APP_SHA, HISTORICAL_NOTEBOOK_SHA, build_anchor_document


def sha256(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def create_anchor(source):
    source = Path(source)
    payload = json.loads(source.read_text(encoding="utf-8"))
    if payload.get("application_sha") != APP_SHA:
        raise ValueError("source application_sha must match the pinned application SHA")
    if payload.get("notebook_revision") != HISTORICAL_NOTEBOOK_SHA:
        raise ValueError("source notebook_revision must match the historical S6 notebook SHA")
    trials = []
    for trial in payload.get("trials", []):
        raw = Path(trial["raw_bundle"])
        if not raw.is_absolute():
            raw = source.parent / raw
        if not raw.is_file():
            raise ValueError(f"raw S6 bundle is missing: {raw}")
        trials.append({**_read_historical_s6_bundle(raw, trial, payload["concurrency"]),
                       "raw_bundle_sha256": sha256(raw)})
    return build_anchor_document(payload["concurrency"], trials,
                                 application_sha=payload["application_sha"],
                                 notebook_revision=payload["notebook_revision"])


def _read_historical_s6_bundle(path, trial, concurrency):
    """Derive S6 operation counts from the pinned notebook's raw CSV ZIP bundle."""
    try:
        archive = zipfile.ZipFile(path)
    except (OSError, zipfile.BadZipFile) as error:
        raise ValueError(f"raw S6 bundle must be a readable historical results ZIP: {path}") from error
    with archive:
        if archive.testzip() is not None:
            raise ValueError(f"raw S6 bundle failed its ZIP CRC check: {path}")
        names = archive.namelist()
        environment_files = [name for name in names if name.endswith("env.json")]
        raw_name = f"raw_S6_mixed_sessions_{concurrency}.csv.gz"
        raw_files = [name for name in names if name.endswith(raw_name)]
        if len(environment_files) != 1 or len(raw_files) != 1:
            raise ValueError(f"bundle must contain exactly one env.json and {raw_name}")
        environment = json.loads(archive.read(environment_files[0]))
        config = environment.get("cfg", {})
        if (environment.get("commit") != APP_SHA or environment.get("resolved_sha") != APP_SHA or
                environment.get("notebook_revision") != HISTORICAL_NOTEBOOK_SHA):
            raise ValueError("raw bundle application or notebook revision does not match the historical pins")
        if (config.get("DURATION") != 30 or config.get("WARMUP") != 5 or
                config.get("N_USERS") != 50_000 or config.get("SEED") != 42 or
                concurrency not in config.get("S6_CONC", [])):
            raise ValueError("raw bundle does not match the fixed historical S6 environment")
        counts = {"recommendations": 0, "swipes": 0, "matches": 0}
        operation_names = {"GET /recommendations": "recommendations",
                           "POST /swipes": "swipes",
                           "GET /matches": "matches"}
        raw_bytes = gzip.decompress(archive.read(raw_files[0]))
        rows = csv.DictReader(io.StringIO(raw_bytes.decode("utf-8")))
        if not rows.fieldnames or "name" not in rows.fieldnames:
            raise ValueError("historical S6 raw CSV must contain the per-request 'name' column")
        for row in rows:
            operation = operation_names.get(row.get("name"))
            if operation:
                counts[operation] += 1
        if any(count <= 0 for count in counts.values()):
            raise ValueError("historical raw S6 CSV has no requests for one or more required operations")
        return {"trial_id": trial["trial_id"], "duration_s": config["DURATION"],
                "operation_counts": counts}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path, help="JSON with per-run HTTP counts and raw S6 bundle paths")
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    anchor = create_anchor(args.source)
    args.output.write_text(json.dumps(anchor, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
