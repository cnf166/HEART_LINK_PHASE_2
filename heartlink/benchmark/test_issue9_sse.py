import unittest

from issue9_sse import SseFrameParser, parse_sse_frame, receipt_record


class Issue9SseTest(unittest.TestCase):
    def test_parses_event_identifier_and_minimal_notification_data(self):
        event = parse_sse_frame(["id: 42", "event: match.created",
                                 'data: {"notification_id":42,"match_id":8}'])
        self.assertEqual(event["event_id"], "42")
        self.assertEqual(event["event_name"], "match.created")
        self.assertEqual(event["notification_id"], "42")
        self.assertNotIn("match_id", event)

    def test_flags_missing_ids_without_recording_payloads(self):
        event = parse_sse_frame(["event: match.created", 'data: {"match_id":8}'])
        self.assertTrue(event["missing_notification_id"])
        record = receipt_record(event, receiver_id=5, utc_ns=100, monotonic_ns=200)
        self.assertEqual(record["notification_id"], None)
        self.assertNotIn("data", record)

    def test_stream_parser_handles_split_lines_and_multiple_frames_per_chunk(self):
        parser = SseFrameParser()
        events = parser.feed(b"id: 1\nevent: match.created\ndata: {\"notification_id\":1}\n\n"
                             b"id: 2\nevent: match.created\ndata: {\"notification_id\":2}\n\n")
        self.assertEqual([event["notification_id"] for event in events], ["1", "2"])

        parser = SseFrameParser()
        events = parser.feed(b"id: 3\nevent: match.created\ndata: {\"notification_")
        events += parser.feed(b"id\":3}\n\n")
        self.assertEqual([event["notification_id"] for event in events], ["3"])


if __name__ == "__main__":
    unittest.main()
