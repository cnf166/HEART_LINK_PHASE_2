"""SSE event parser and benchmark-only receiver for notification delivery."""

import argparse
import asyncio
import json
import time
from pathlib import Path

from issue9_monitor import JsonlWriter


def parse_sse_frame(lines):
    fields = {}
    data = []
    for line in lines:
        if not line or line.startswith(":"):
            continue
        key, sep, value = line.partition(":")
        if not sep:
            value = ""
        elif value.startswith(" "):
            value = value[1:]
        if key == "data":
            data.append(value)
        elif key in ("id", "event"):
            fields[key] = value
    payload = None
    if data:
        try:
            payload = json.loads("\n".join(data))
        except (ValueError, TypeError):
            payload = None
    event_name = fields.get("event")
    notification_id = payload.get("notification_id") if isinstance(payload, dict) else None
    return {"event_id": fields.get("id"), "event_name": event_name,
            "notification_id": str(notification_id) if notification_id is not None else None,
            "missing_notification_id": event_name == "match.created" and notification_id is None,
            "malformed_data": bool(data and payload is None)}


def receipt_record(event, *, receiver_id, utc_ns=None, monotonic_ns=None):
    return {"type": "notification_receipt", "receiver_id": receiver_id,
            "event_id": event.get("event_id"), "notification_id": event.get("notification_id"),
            "event_name": event.get("event_name"),
            "missing_notification_id": event.get("missing_notification_id", False),
            "malformed_data": event.get("malformed_data", False),
            "received_utc_ns": time.time_ns() if utc_ns is None else utc_ns,
            "received_monotonic_ns": time.monotonic_ns() if monotonic_ns is None else monotonic_ns}


class SseFrameParser:
    """Incrementally decode SSE frames across arbitrary network chunk boundaries."""

    def __init__(self):
        self._buffer = ""
        self._lines = []

    def feed(self, chunk):
        self._buffer += chunk.decode("utf-8", errors="replace") if isinstance(chunk, bytes) else str(chunk)
        events = []
        while "\n" in self._buffer:
            line, self._buffer = self._buffer.split("\n", 1)
            line = line.removesuffix("\r")
            if line:
                self._lines.append(line)
            elif self._lines:
                events.append(parse_sse_frame(self._lines))
                self._lines.clear()
        return events


async def receive_one(session, receiver, writer, stop):
    receiver_id = receiver["receiver_id"]
    headers = {"Accept": "text/event-stream", "Authorization": f"Bearer {receiver['token']}"}
    reconnects = 0
    last_event_id = None
    while not stop.is_set():
        if last_event_id:
            headers["Last-Event-ID"] = last_event_id
        parser = SseFrameParser()
        try:
            async with session.get(receiver["url"], headers=headers) as response:
                writer.write({"type": "sse_connection", "receiver_id": receiver_id,
                              "state": "connected", "status": response.status,
                              "last_event_id": last_event_id,
                              "utc_ns": time.time_ns(), "monotonic_ns": time.monotonic_ns()})
                async for raw in response.content.iter_any():
                    if stop.is_set():
                        break
                    for event in parser.feed(raw):
                        if event.get("event_id"):
                            last_event_id = event["event_id"]
                        if event.get("event_name") == "match.created" or event.get("notification_id"):
                            writer.write(receipt_record(event, receiver_id=receiver_id))
        except (TimeoutError, OSError) as error:
            writer.write({"type": "sse_connection", "receiver_id": receiver_id,
                          "state": "disconnected", "error": f"{type(error).__name__}: {error}",
                          "utc_ns": time.time_ns(), "monotonic_ns": time.monotonic_ns()})
        except Exception as error:
            writer.write({"type": "sse_connection", "receiver_id": receiver_id,
                          "state": "disconnected", "error": f"{type(error).__name__}: {error}",
                          "utc_ns": time.time_ns(), "monotonic_ns": time.monotonic_ns()})
        if not stop.is_set():
            reconnects += 1
            writer.write({"type": "sse_reconnect", "receiver_id": receiver_id,
                          "attempt": reconnects, "utc_ns": time.time_ns(),
                          "monotonic_ns": time.monotonic_ns()})
            await asyncio.sleep(min(5.0, 0.25 * reconnects))


async def receive_all(receivers, writer, duration_s):
    import aiohttp
    stop = asyncio.Event()
    timeout = aiohttp.ClientTimeout(total=None, connect=20, sock_read=None)
    connector = aiohttp.TCPConnector(limit=0, enable_cleanup_closed=True)
    async with aiohttp.ClientSession(timeout=timeout, connector=connector) as session:
        tasks = [asyncio.create_task(receive_one(session, receiver, writer, stop))
                 for receiver in receivers]
        try:
            await asyncio.sleep(duration_s)
        finally:
            stop.set()
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifest", type=Path, help="private JSON list of receiver IDs, URLs, and bearer tokens")
    parser.add_argument("output", type=Path)
    parser.add_argument("--duration", type=float, required=True)
    args = parser.parse_args()
    receivers = json.loads(args.manifest.read_text(encoding="utf-8"))
    writer = JsonlWriter(args.output)
    try:
        asyncio.run(receive_all(receivers, writer, args.duration))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
