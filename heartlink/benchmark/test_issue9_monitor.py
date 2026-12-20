import unittest

from issue9_monitor import Issue9Monitor, SAMPLER_INTERVALS_MS, make_sample_record


class Issue9MonitorMetadataTest(unittest.TestCase):
    def test_sampler_intervals_and_timing_metadata(self):
        self.assertEqual(SAMPLER_INTERVALS_MS,
                         {"pg_activity_ms": 250, "locks_ms": 1000, "process_ms": 1000})
        record = make_sample_record("pg_activity", 1_000_000, 1_100_000, 1_350_000,
                                    payload={"active": 3})
        self.assertEqual(record["query_duration_ns"], 250_000)
        self.assertEqual(record["scheduled_monotonic_ns"], 1_000_000)
        self.assertEqual(record["sample_monotonic_ns"], 1_100_000)
        self.assertEqual(record["payload"]["active"], 3)

    def test_sampler_errors_and_missed_samples_are_explicit(self):
        record = make_sample_record("pg_activity", 1_000_000, 1_500_000, 1_550_000,
                                    error="connection lost", interval_ns=250_000)
        self.assertEqual(record["error"], "connection lost")
        self.assertTrue(record["missed_deadline"])
        self.assertEqual(record["missed_deadlines"], 2)
        self.assertNotIn("payload", record)

    def test_query_errors_are_written_and_counted(self):
        class Writer:
            def __init__(self): self.rows = []
            def write(self, row): self.rows.append(row)

        monitor = Issue9Monitor("unused", 1, 2, "/tmp/not-used.jsonl")
        monitor.writer = Writer()
        monitor._query_sample(None, "pg_activity", 1, lambda: (_ for _ in ()).throw(RuntimeError("db down")),
                              250_000_000)
        self.assertEqual(monitor.errors["pg_activity"], 1)
        self.assertIn("db down", monitor.writer.rows[0]["error"])


if __name__ == "__main__":
    unittest.main()
