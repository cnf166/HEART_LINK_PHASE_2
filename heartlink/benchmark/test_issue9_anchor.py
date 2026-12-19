import hashlib
import gzip
import io
import json
import tempfile
import unittest
import zipfile
from pathlib import Path

from issue9_anchor import create_anchor
from issue9_workload import APP_SHA, HISTORICAL_NOTEBOOK_SHA


class Issue9AnchorTest(unittest.TestCase):
    def test_anchor_derives_counts_and_hashes_validated_historical_raw_bundle(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            trials = []
            for index, counts in enumerate(((120, 36, 6), (150, 60, 12), (180, 84, 18))):
                raw = root / f"raw-{index}.zip"
                csv_data = "t0,name,tag,lat_ms,status,ok\n" + "".join(
                    ["0.1,GET /recommendations,all,1,200,True\n"] * counts[0] +
                    ["0.2,POST /swipes,all,1,201,True\n"] * counts[1] +
                    ["0.3,GET /matches,all,1,200,True\n"] * counts[2])
                environment = {"commit": APP_SHA, "resolved_sha": APP_SHA,
                    "notebook_revision": HISTORICAL_NOTEBOOK_SHA,
                    "cfg": {"DURATION": 30, "WARMUP": 5, "N_USERS": 50_000,
                            "SEED": 42, "S6_CONC": [8, 32, 64]}}
                with zipfile.ZipFile(raw, "w", zipfile.ZIP_DEFLATED) as archive:
                    archive.writestr("results/env.json", json.dumps(environment))
                    archive.writestr("results/raw_S6_mixed_sessions_8.csv.gz", gzip.compress(csv_data.encode()))
                trials.append({"trial_id": f"s6-8-{index}", "raw_bundle": raw.name})
            source = root / "counts.json"
            source.write_text(json.dumps({"application_sha": APP_SHA,
                "notebook_revision": HISTORICAL_NOTEBOOK_SHA, "concurrency": 8,
                "trials": trials}), encoding="utf-8")
            anchor = create_anchor(source)
            self.assertEqual(anchor["trial_rates"][0],
                             {"recommendations": 4.0, "swipes": 1.2, "matches": 0.2})
            self.assertEqual(anchor["trial_provenance"][0]["raw_bundle_sha256"],
                             hashlib.sha256((root / "raw-0.zip").read_bytes()).hexdigest())
            total = sum(anchor["trial_rates"][1].values())
            self.assertNotEqual(anchor["trial_rates"][1]["swipes"] / total, 5 / 6.2)

    def test_wrong_source_pin_is_rejected(self):
        with tempfile.TemporaryDirectory() as temp:
            source = Path(temp) / "counts.json"
            source.write_text(json.dumps({"application_sha": "latest",
                "notebook_revision": HISTORICAL_NOTEBOOK_SHA, "concurrency": 8,
                "trials": []}), encoding="utf-8")
            with self.assertRaises(ValueError):
                create_anchor(source)


if __name__ == "__main__":
    unittest.main()
