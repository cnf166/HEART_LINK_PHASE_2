import unittest

from issue9_workload import (
    OPERATIONS,
    build_anchor_document,
    build_plan,
)


class Issue9WorkloadTest(unittest.TestCase):
    def setUp(self):
        self.anchor = build_anchor_document(8, [
            {"trial_id": "s6-8-a", "duration_s": 5,
             "operation_counts": {"recommendations": 50, "swipes": 250, "matches": 10},
             "raw_bundle_sha256": "a" * 64},
            {"trial_id": "s6-8-b", "duration_s": 5,
             "operation_counts": {"recommendations": 55, "swipes": 275, "matches": 12},
             "raw_bundle_sha256": "b" * 64},
            {"trial_id": "s6-8-c", "duration_s": 5,
             "operation_counts": {"recommendations": 60, "swipes": 300, "matches": 11},
             "raw_bundle_sha256": "c" * 64},
        ])

    def test_control_profile_uses_measured_http_rates_not_session_slots(self):
        anchor = build_anchor_document(8, [
            {"trial_id": "s6-control-a", "duration_s": 1,
             "operation_counts": {"recommendations": 10, "swipes": 30, "matches": 2},
             "raw_bundle_sha256": "1" * 64},
            {"trial_id": "s6-control-b", "duration_s": 1,
             "operation_counts": {"recommendations": 11, "swipes": 12, "matches": 1},
             "raw_bundle_sha256": "2" * 64},
            {"trial_id": "s6-control-c", "duration_s": 1,
             "operation_counts": {"recommendations": 12, "swipes": 18, "matches": 3},
             "raw_bundle_sha256": "3" * 64},
        ])
        plan = build_plan(anchor, 0, 100, total_operations=3100, mode="control")
        self.assertEqual(plan["planned_counts"], {"recommendations": 1100, "swipes": 1800,
                                                   "matches": 200, "chat_reads": 0,
                                                   "message_sends": 0})
        self.assertEqual(plan["s6_parameters"]["operation_shares_source"],
                         "median observed per-operation S6 rates")

    def test_chat_shares_keep_read_send_split_and_normalize_residual_s6(self):
        expected = {
            0.10: {"chat_reads": 0.08, "message_sends": 0.02},
            0.25: {"chat_reads": 0.20, "message_sends": 0.05},
            0.50: {"chat_reads": 0.40, "message_sends": 0.10},
        }
        for share, chat in expected.items():
            with self.subTest(share=share):
                plan = build_plan(self.anchor, share, 100, total_operations=10_000)
                self.assertAlmostEqual(plan["configured_shares"]["chat_reads"], chat["chat_reads"])
                self.assertAlmostEqual(plan["configured_shares"]["message_sends"], chat["message_sends"])
                self.assertAlmostEqual(sum(plan["configured_shares"].values()), 1.0)
                residual = {op: plan["configured_shares"][op] / (1 - share)
                            for op in ("recommendations", "swipes", "matches")}
                total = sum(residual.values())
                self.assertAlmostEqual(total, 1.0)
                self.assertAlmostEqual(residual["recommendations"], 11 / 68.2)
                self.assertAlmostEqual(residual["swipes"], 55 / 68.2)
                self.assertAlmostEqual(residual["matches"], 2.2 / 68.2)

    def test_deterministic_counts_and_matched_isolated_rate(self):
        mixed = build_plan(self.anchor, 0.25, 100, total_operations=10_000, seed=9)
        same = build_plan(self.anchor, 0.25, 100, total_operations=10_000, seed=9)
        self.assertEqual(mixed, same)
        self.assertEqual(sum(mixed["planned_counts"].values()), 10_000)
        for operation in OPERATIONS:
            with self.subTest(operation=operation):
                isolated = build_plan(self.anchor, 0.25, 100, total_operations=10_000,
                                      seed=9, mode="isolated", operation=operation)
                self.assertEqual(isolated["planned_counts"][operation], mixed["planned_counts"][operation])
                self.assertEqual(isolated["target_rates"][operation], mixed["target_rates"][operation])
                self.assertEqual([op for op in OPERATIONS if isolated["planned_counts"][op] > 0],
                                 [operation])

    def test_warmup_is_offered_as_a_separate_load_phase(self):
        plan = build_plan(self.anchor, 0.25, 30, total_operations=3000, warmup_s=10)
        self.assertEqual(sum(plan["warmup_counts"].values()), plan["warmup_total_operations"])
        self.assertEqual(plan["warmup_total_operations"] % 100, 0)
        self.assertEqual(plan["warmup_counts"]["chat_reads"],
                         plan["warmup_total_operations"] * 0.20)
        self.assertEqual(plan["warmup_counts"]["message_sends"],
                         plan["warmup_total_operations"] * 0.05)

    def test_control_mode_is_the_original_non_chat_mix(self):
        plan = build_plan(self.anchor, 0, 100, total_operations=6200, mode="control")
        medians = plan["anchor_median_rates"]
        total_rate = sum(medians.values())
        for operation, rate in medians.items():
            self.assertAlmostEqual(plan["configured_shares"][operation], rate / total_rate)
        self.assertEqual(plan["planned_counts"], {"recommendations": 1000, "swipes": 5000,
                                                   "matches": 200, "chat_reads": 0,
                                                   "message_sends": 0})

    def test_rejects_wrong_pins_or_unsupported_chat_share(self):
        bad = dict(self.anchor, application_sha="latest")
        with self.assertRaises(ValueError):
            build_plan(bad, 0.10, 100, total_operations=1000)
        with self.assertRaises(ValueError):
            build_plan(self.anchor, 0.15, 100, total_operations=1000)

    def test_anchor_requires_three_distinct_raw_bundles(self):
        with self.assertRaises(ValueError):
            build_anchor_document(8, self.anchor["trial_provenance"][:2])

    def test_anchor_rates_must_match_hashed_bundle_counts_and_durations(self):
        tampered = dict(self.anchor)
        tampered["trial_rates"] = [dict(row) for row in self.anchor["trial_rates"]]
        tampered["trial_rates"][0]["swipes"] += 1
        with self.assertRaisesRegex(ValueError, "does not match"):
            build_plan(tampered, 0.10, 30, total_operations=1000)


if __name__ == "__main__":
    unittest.main()
