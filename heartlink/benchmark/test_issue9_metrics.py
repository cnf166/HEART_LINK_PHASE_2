import unittest

from issue9_metrics import account_requests, validate_metadata, reconcile_notifications
from issue9_workload import APP_SHA, DRIVER_REFERENCE_SHA, HISTORICAL_NOTEBOOK_SHA


class Issue9MetricsTest(unittest.TestCase):
    def test_request_accounting_exposes_delays_drops_and_terminal_outcomes(self):
        result = account_requests(scheduled=100, started=96, completed=90, rejected=2,
                                  timed_out=3, failed=1, dropped=4, in_flight=2,
                                  delayed_started=7)
        self.assertEqual(result["unstarted_rate"], 0.04)
        self.assertEqual(result["completed_rate"], 0.90)
        self.assertEqual(result["delayed_started"], 7)

    def test_request_accounting_rejects_unaccounted_requests(self):
        with self.assertRaises(ValueError):
            account_requests(scheduled=10, started=9, completed=8, rejected=0,
                             timed_out=0, failed=0, dropped=0, in_flight=0)

    def test_metadata_requires_pins_settings_and_workload_proportions(self):
        valid = {"application_sha": APP_SHA, "benchmark_driver_sha": APP_SHA,
                 "benchmark_driver_reference_sha": DRIVER_REFERENCE_SHA,
                 "benchmark_driver_source_sha256": "a" * 64,
                 "notebook_revision": HISTORICAL_NOTEBOOK_SHA,
                 "environment": {"java": "21", "postgresql": "16.16", "cpu": "4"},
                 "effective_pool": {"maximum": 10, "minimum_idle": 10,
                                    "connection_timeout_ms": 30000, "idle_timeout_ms": 600000,
                                    "max_lifetime_ms": 1800000, "version": "7.0.2",
                                    "version_evidence": "HikariConfig package Implementation-Version"},
                 "tomcat": {"max_threads": 200}, "workload": {"seed": 42, "warmup_s": 5,
                 "duration_s": 30, "concurrency": 8, "configured_shares": {"swipes": 1},
                 "actual_shares": {"swipes": 1}},
                 "samplers": {"pg_activity_ms": 250, "locks_ms": 1000, "process_ms": 1000}}
        validate_metadata(valid)
        with self.assertRaises(ValueError):
            validate_metadata({**valid, "application_sha": "main"})

    def test_notification_stages_report_writes_emits_receipts_and_delivery(self):
        result = reconcile_notifications(
            [{"notification_id": "1"}, {"notification_id": "2"}],
            [{"notification_id": "1", "success": True},
             {"notification_id": "2", "success": False}],
            [{"notification_id": "1"}, {"notification_id": "1"},
             {"notification_id": "unknown"}, {"notification_id": None}],
        )
        self.assertEqual(result["notification_writes"], 2)
        self.assertEqual(result["events_emitted"], 1)
        self.assertEqual(result["events_received"], 4)
        self.assertEqual(result["unique_received"], 2)
        self.assertEqual(result["duplicate_receipts"], 1)
        self.assertEqual(result["unknown_receipts"], 1)
        self.assertEqual(result["missing_id_receipts"], 1)
        self.assertEqual(result["delivery_success_rate"], 1.0)


if __name__ == "__main__":
    unittest.main()
