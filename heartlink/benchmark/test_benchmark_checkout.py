import ast
import json
import re
import subprocess
import tempfile
import unittest
from pathlib import Path


BENCHMARK = Path(__file__).resolve().parent
REPO = BENCHMARK.parents[1]
NOTEBOOK = BENCHMARK / "issue9_bench.ipynb"
CONTROL_DRIVER = BENCHMARK / "measure_simulated_traffic.js"
ISSUE9_DRIVER = BENCHMARK / "measure_issue9_fairness.js"
PHASE_1_SHA = "b7fd0cb593838db99cea2e165a6b9513621dbe6f"
BASELINE_SHA = "6703b4fe7c33d319a0eb9154033e9719d3e48974"
HISTORICAL_NOTEBOOK_SHA = "1080aea8722c4a0d8efeedb9fc90ac4e31c73f6d"
HISTORICAL_NOTEBOOK_BLOB = "3eac6b5409eddb56ba6e8995e307c99c16dcd7ef"


def git(repo, *args):
    return subprocess.check_output(["git", "-C", str(repo), *args], text=True).strip()


def active_notebook_checkout():
    """Load active checkout helper without running benchmark cells."""
    notebook = json.loads(NOTEBOOK.read_text(encoding="utf-8"))
    for cell in notebook["cells"]:
        if cell["cell_type"] != "code":
            continue
        syntax = ast.parse("".join(cell["source"]))
        for statement in syntax.body:
            if isinstance(statement, ast.FunctionDef) and statement.name == "checkout_benchmark":
                namespace = dict(re=re, subprocess=subprocess, Path=Path)
                exec(compile(ast.Module(body=[statement], type_ignores=[]), str(NOTEBOOK), "exec"), namespace)
                return namespace["checkout_benchmark"]
    raise AssertionError("issue9_bench.ipynb does not define checkout_benchmark")


class BenchmarkCheckoutTest(unittest.TestCase):
    def test_switching_pins_checks_out_exact_commit_and_records_provenance(self):
        checkout = active_notebook_checkout()
        candidate = git(REPO, "rev-parse", "HEAD")
        repository = REPO.as_uri()
        with tempfile.TemporaryDirectory() as temp:
            pins = (
                (PHASE_1_SHA, PHASE_1_SHA),
                (BASELINE_SHA, BASELINE_SHA),
                (candidate, candidate),
            )
            for index, (requested, expected) in enumerate(pins):
                with self.subTest(requested=requested):
                    # Each run uses a separate checkout; the prior run stays intact.
                    source = Path(temp) / f"checkout-{index}"
                    provenance = checkout(repository, requested, HISTORICAL_NOTEBOOK_SHA, source)
                    self.assertEqual(git(source, "rev-parse", "HEAD"), expected)
                    self.assertEqual(
                        provenance,
                        dict(repository=repository, requested_ref=requested,
                             resolved_sha=expected, notebook_revision=HISTORICAL_NOTEBOOK_SHA),
                    )
            self.assertEqual(git(Path(temp) / "checkout-0", "rev-parse", "HEAD"), PHASE_1_SHA)

    def test_rejects_unpinned_or_unresolved_refs(self):
        checkout = active_notebook_checkout()
        repository = REPO.as_uri()
        with tempfile.TemporaryDirectory() as temp:
            source = Path(temp) / "source"
            for ref in ("main-phase-2", "latest", "6703b4f"):
                with self.subTest(ref=ref), self.assertRaisesRegex(ValueError, "SHA"):
                    checkout(repository, ref, HISTORICAL_NOTEBOOK_SHA, source)
            self.assertFalse(source.exists())
            with self.assertRaisesRegex(RuntimeError, "0{40}"):
                checkout(repository, "0" * 40, HISTORICAL_NOTEBOOK_SHA, source)
            self.assertTrue((source / ".git").is_dir())

    def test_requires_notebook_revision_before_checkout(self):
        checkout = active_notebook_checkout()
        with tempfile.TemporaryDirectory() as temp:
            source = Path(temp) / "source"
            with self.assertRaisesRegex(ValueError, "NOTEBOOK_REVISION"):
                checkout(REPO.as_uri(), BASELINE_SHA, " ", source)
            self.assertFalse(source.exists())

    def test_active_driver_exists_and_historical_notebook_blob_is_immutable(self):
        self.assertTrue(CONTROL_DRIVER.is_file())
        self.assertTrue(ISSUE9_DRIVER.is_file())
        self.assertNotEqual(NOTEBOOK.name, "heartlink_kaggle_bench.ipynb")
        blob = git(REPO, "rev-parse", f"{HISTORICAL_NOTEBOOK_SHA}:heartlink/benchmark/heartlink_kaggle_bench.ipynb")
        self.assertEqual(blob, HISTORICAL_NOTEBOOK_BLOB)
        historical = git(REPO, "show", f"{HISTORICAL_NOTEBOOK_SHA}:heartlink/benchmark/heartlink_kaggle_bench.ipynb")
        self.assertIn("S6_CONC=[8, 32, 64]", historical)
        self.assertIn('rng.random() < 0.4', historical)


if __name__ == "__main__":
    unittest.main()
