import unittest

from issue9_workload import build_anchor_document
from issue11_workload import (
    MIXED_S6_ANCHOR_CONCURRENCY,
    S7_HIST,
    S7_POLLERS,
    S7_POLL_S,
    STRATEGIES,
    build_issue11_matrix,
    build_issue11_plan,
)


class Issue11WorkloadTest(unittest.TestCase):
    def setUp(self):
        self.anchor32 = build_anchor_document(32, [
            {"trial_id": "s6-32-a", "duration_s": 30,
             "operation_counts": {"recommendations": 600, "swipes": 3000, "matches": 120},
             "raw_bundle_sha256": "a" * 64},
            {"trial_id": "s6-32-b", "duration_s": 30,
             "operation_counts": {"recommendations": 630, "swipes": 3150, "matches": 126},
             "raw_bundle_sha256": "b" * 64},
            {"trial_id": "s6-32-c", "duration_s": 30,
             "operation_counts": {"recommendations": 660, "swipes": 3300, "matches": 132},
             "raw_bundle_sha256": "c" * 64},
        ])

    def test_uses_inherited_s7_values_and_marks_history_sizes_provisional(self):
        self.assertEqual(S7_HIST, (0, 1000, 10000))
        self.assertEqual(S7_POLLERS, (200, 1000))
        self.assertEqual(S7_POLL_S, 2.0)
        self.assertEqual(MIXED_S6_ANCHOR_CONCURRENCY, 32)

        plan = build_issue11_plan(
            strategy="cursor",
            run_family="isolated_idle",
            pollers=1000,
            history_size=10000,
            application_sha="a" * 40,
        )
        self.assertEqual(plan["chat_experiment_mode"], "cursor")
        self.assertEqual(plan["active_send_rate_per_s"], 0.0)
        self.assertTrue(plan["history_sizes_provenance"]["provisional"])
        self.assertTrue(plan["history_sizes_provenance"]["requires_team_confirmation"])
        self.assertIn("1080aea8722c4a0d8efeedb9fc90ac4e31c73f6d",
                      plan["history_sizes_provenance"]["source"])

    def test_all_three_strategies_share_identical_fixtures_and_only_vary_delivery_mode(self):
        plans = {
            strategy: build_issue11_plan(
                strategy=strategy,
                run_family="isolated_active",
                pollers=200,
                history_size=1000,
                duration_s=60,
                warmup_s=10,
                seed=42,
                application_sha="b" * 40,
            )
            for strategy in STRATEGIES
        }
        self.assertEqual(plans["baseline"]["chat_experiment_mode"], "disabled")
        self.assertEqual(plans["cursor"]["chat_experiment_mode"], "cursor")
        self.assertEqual(plans["sse"]["chat_experiment_mode"], "sse")
        for key in ("fixtures", "seed", "warmup_s", "duration_s", "drain_s",
                    "pollers", "poll_interval_s", "history_size", "active_send_rate_per_s",
                    "application_sha"):
            self.assertEqual(plans["baseline"][key], plans["cursor"][key])
            self.assertEqual(plans["cursor"][key], plans["sse"][key])

    def test_mixed_plan_requires_verified_c32_s6_anchor_and_attaches_control_schedule(self):
        with self.assertRaises(ValueError):
            build_issue11_plan(
                strategy="baseline",
                run_family="mixed",
                pollers=200,
                history_size=0,
                application_sha="c" * 40,
            )

        plan = build_issue11_plan(
            strategy="sse",
            run_family="mixed",
            pollers=1000,
            history_size=1000,
            s6_anchor=self.anchor32,
            application_sha="c" * 40,
        )
        self.assertEqual(plan["s6_background_plan"]["mode"], "control")
        self.assertEqual(plan["s6_background_plan"]["concurrency"], 32)
        self.assertEqual(plan["s6_background_plan"]["planned_counts"]["chat_reads"], 0)
        self.assertGreater(plan["s6_background_plan"]["planned_counts"]["recommendations"], 0)
        self.assertGreater(plan["s6_background_plan"]["planned_counts"]["swipes"], 0)

    def test_rejects_invalid_combinations_and_builds_full_matrix_manifest(self):
        with self.assertRaises(ValueError):
            build_issue11_plan(strategy="cursor", run_family="reconnect_churn",
                               pollers=200, history_size=1000, application_sha="d" * 40)
        with self.assertRaises(ValueError):
            build_issue11_plan(strategy="baseline", run_family="isolated_idle",
                               pollers=500, history_size=1000, application_sha="d" * 40)
        with self.assertRaises(ValueError):
            build_issue11_plan(strategy="baseline", run_family="isolated_idle",
                               pollers=200, history_size=500, application_sha="d" * 40)

        matrix = build_issue11_matrix(s6_anchor=self.anchor32, application_sha="e" * 40, trials=3)
        # 54 isolated_idle + 54 isolated_active + 54 mixed + 12 reconnect_churn = 174 trials
        self.assertEqual(len(matrix["trials"]), 174)
        self.assertEqual(matrix["summary"]["by_family"], {
            "isolated_idle": 54,
            "isolated_active": 54,
            "mixed": 54,
            "reconnect_churn": 12,
        })


if __name__ == "__main__":
    unittest.main()
