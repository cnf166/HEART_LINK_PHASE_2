"""Issue #11 chat delivery client state machine, SSE hint parser, and workload driver."""

import asyncio
import json
import random
import time
import urllib.request

from issue11_metrics import compute_visibility_metrics, reconcile_chat_delivery


def parse_chat_sse_frame(lines):
    """Parse one SSE frame from /api/v1/experimental/chat/stream."""
    fields = {}
    data_lines = []
    for line in lines:
        if not line or line.startswith(":"):
            continue
        key, sep, value = line.partition(":")
        if not sep:
            value = ""
        elif value.startswith(" "):
            value = value[1:]
        if key == "data":
            data_lines.append(value)
        elif key in ("id", "event"):
            fields[key] = value
    payload = None
    if data_lines:
        try:
            payload = json.loads("\n".join(data_lines))
        except (ValueError, TypeError):
            payload = None
    event_name = fields.get("event")
    match_id = payload.get("match_id") if isinstance(payload, dict) else None
    message_id = payload.get("message_id") if isinstance(payload, dict) else None
    contains_forbidden = isinstance(payload, dict) and any(
        k in payload for k in ("content", "sender_id", "created_at")
    )
    return {
        "event_id": fields.get("id"),
        "event_name": event_name,
        "match_id": int(match_id) if isinstance(match_id, int) else None,
        "message_id": int(message_id) if isinstance(message_id, int) else None,
        "malformed_data": bool(data_lines and payload is None),
        "contains_forbidden_content": contains_forbidden,
    }


class ChatSseFrameParser:
    """Incrementally decode chat SSE frames across arbitrary network chunk boundaries."""

    def __init__(self):
        self._buffer = ""
        self._lines = []
        self.connected = False

    def feed(self, chunk):
        self._buffer += chunk.decode("utf-8", errors="replace") if isinstance(chunk, bytes) else str(chunk)
        events = []
        while "\n" in self._buffer:
            line, self._buffer = self._buffer.split("\n", 1)
            line = line.removesuffix("\r")
            if line.startswith(":"):
                if "connected" in line:
                    self.connected = True
                continue
            if line:
                self._lines.append(line)
            elif self._lines:
                parsed = parse_chat_sse_frame(self._lines)
                self._lines.clear()
                if parsed["event_name"] == "message.created" or parsed["message_id"] is not None:
                    events.append(parsed)
        return events


class ChatMatchClientState:
    """Per-match client view enforcing client-visible deduplication and hint coalescing."""

    def __init__(self, match_id, initial_last_seen_id=0):
        self.match_id = int(match_id)
        self.initial_last_seen_id = int(initial_last_seen_id)
        self.last_seen_id = int(initial_last_seen_id)
        self.visible_ids = set()
        self.visible_events = []
        self.duplicate_visible_renders = 0
        self.duplicate_http_rows_seen = 0
        self.seen_hint_ids = set()
        self.duplicate_hints = 0
        self._fetch_in_flight = False
        self._fetch_again = False

    def apply_messages(self, items, *, observed_monotonic_ns):
        """Merge retrieved durable rows in ascending ID order with client-visible deduplication."""
        ordered = sorted(items, key=lambda row: int(row["id"]))
        newly_visible = []
        for row in ordered:
            mid = int(row["id"])
            if mid <= self.initial_last_seen_id:
                continue
            if mid in self.visible_ids:
                self.duplicate_http_rows_seen += 1
                continue
            self.visible_ids.add(mid)
            self.visible_events.append({
                "match_id": self.match_id,
                "message_id": mid,
                "visible_monotonic_ns": observed_monotonic_ns,
            })
            newly_visible.append(mid)
            if mid > self.last_seen_id:
                self.last_seen_id = mid
        return newly_visible

    def register_hint(self, message_id):
        """Record an SSE hint; return True if caller should immediately start an `after` fetch."""
        mid = int(message_id)
        if mid in self.seen_hint_ids:
            self.duplicate_hints += 1
        else:
            self.seen_hint_ids.add(mid)
        if mid <= self.last_seen_id:
            return False
        if self._fetch_in_flight:
            self._fetch_again = True
            return False
        return True

    def begin_fetch(self):
        if self._fetch_in_flight:
            self._fetch_again = True
            return False
        self._fetch_in_flight = True
        self._fetch_again = False
        return True

    def finish_fetch_needs_retry(self):
        self._fetch_in_flight = False
        retry = self._fetch_again
        self._fetch_again = False
        return retry


def _urllib_json(method, url, token, payload=None, timeout=15):
    headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}
    data = None
    if payload is not None:
        headers["Content-Type"] = "application/json"
        data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read()
        return resp.status, json.loads(raw.decode("utf-8")), len(raw)


def run_driver_sync_sanity(*, base_url, strategy, match_id, sender_token, recipient_token,
                           send_count=5, page_limit=2):
    """Short stdlib sanity pass verifying A/B/C client loops without external dependencies."""
    base = base_url.rstrip("/")
    _, initial_page, _ = _urllib_json("GET", f"{base}/api/v1/matches/{match_id}/messages?limit=20",
                                      recipient_token)
    initial_last = max((int(it["id"]) for it in initial_page["items"]), default=0)
    state = ChatMatchClientState(match_id=match_id, initial_last_seen_id=initial_last)

    committed = {}
    for i in range(send_count):
        t_send = time.monotonic_ns()
        status, body, _ = _urllib_json(
            "POST", f"{base}/api/v1/matches/{match_id}/messages", sender_token,
            payload={"content": f"sanity-{strategy}-{i}"},
        )
        if status != 201:
            raise RuntimeError(f"send failed with status {status}")
        committed[int(body["id"])] = t_send

    http_polls = 0
    http_bytes = 0
    if strategy == "baseline":
        _, page, nbytes = _urllib_json("GET", f"{base}/api/v1/matches/{match_id}/messages?limit=20",
                                       recipient_token)
        http_polls += 1
        http_bytes += nbytes
        state.apply_messages(page["items"], observed_monotonic_ns=time.monotonic_ns())
    else:
        # Both cursor polling and SSE reconnect recovery drain forward via `after` until next_after is None.
        cursor = state.last_seen_id
        while True:
            _, page, nbytes = _urllib_json(
                "GET",
                f"{base}/api/v1/experimental/matches/{match_id}/messages?after={cursor}&limit={page_limit}",
                recipient_token,
            )
            http_polls += 1
            http_bytes += nbytes
            state.apply_messages(page["items"], observed_monotonic_ns=time.monotonic_ns())
            if page.get("next_after") is None:
                break
            cursor = int(page["next_after"])

    visibility_ms = [
        (ev["visible_monotonic_ns"] - committed[ev["message_id"]]) / 1e6
        for ev in state.visible_events
        if ev["message_id"] in committed
    ]
    committed_rows = [{"message_id": mid} for mid in committed]
    audit = reconcile_chat_delivery(committed_rows, state.visible_events)
    return {
        "strategy": strategy,
        "committed_ids": sorted(committed),
        "http_poll_requests": http_polls,
        "http_response_bytes": http_bytes,
        "duplicate_http_rows_seen": state.duplicate_http_rows_seen,
        "visibility": compute_visibility_metrics(visibility_ms),
        **audit,
    }


async def run_async_chat_workload(*, base_url, plan, matches, tokens,
                                  on_measure_start=None, on_measure_end=None):
    """Execute one Issue #11 chat workload trial using aiohttp across 200 or 1,000 open chats.

    `matches` is a list of dicts: `{"match_id", "sender_id", "recipient_id", "initial_last_seen_id"}`.
    """
    import aiohttp

    strategy = plan["strategy"]
    duration_s = float(plan["duration_s"])
    warmup_s = float(plan["warmup_s"])
    drain_s = float(plan["drain_s"])
    poll_interval_s = float(plan["poll_interval_s"])
    send_rate = float(plan["active_send_rate_per_s"])
    seed = int(plan["seed"])
    reconnect_cfg = plan.get("reconnect_churn")

    base = base_url.rstrip("/")
    states = {
        int(m["match_id"]): ChatMatchClientState(m["match_id"], m.get("initial_last_seen_id", 0))
        for m in matches
    }
    by_recipient = {}
    for m in matches:
        by_recipient.setdefault(int(m["recipient_id"]), []).append(int(m["match_id"]))

    stats = {
        "poll_requests": 0,
        "poll_errors": 0,
        "poll_response_bytes": 0,
        "send_requests": 0,
        "send_errors": 0,
        "sse_connections_established": 0,
        "sse_reconnects": 0,
        "sse_forbidden_content_frames": 0,
        "reconnect_recovery_samples_ms": [],
    }
    sent_timestamps_ns = {}
    client_hints = []
    stop_event = asyncio.Event()
    measure_start_ns = [None]
    measure_end_ns = [None]

    def in_window(now_ns):
        return (measure_start_ns[0] is not None and now_ns >= measure_start_ns[0]
                and (measure_end_ns[0] is None or now_ns <= measure_end_ns[0]))

    async def fetch_forward(session, match_id, token):
        state = states[match_id]
        if not state.begin_fetch():
            return
        while True:
            cursor = state.last_seen_id
            while True:
                url = f"{base}/api/v1/experimental/matches/{match_id}/messages?after={cursor}&limit=50"
                try:
                    async with session.get(url, headers={"Authorization": f"Bearer {token}"}) as resp:
                        raw = await resp.read()
                        now_ns = time.monotonic_ns()
                        if in_window(now_ns):
                            stats["poll_requests"] += 1
                            stats["poll_response_bytes"] += len(raw)
                        if resp.status != 200:
                            if in_window(now_ns):
                                stats["poll_errors"] += 1
                            break
                        body = json.loads(raw.decode("utf-8"))
                        state.apply_messages(body.get("items", []), observed_monotonic_ns=now_ns)
                        if body.get("next_after") is None:
                            break
                        cursor = int(body["next_after"])
                except Exception:
                    if in_window(time.monotonic_ns()):
                        stats["poll_errors"] += 1
                    break
            if not state.finish_fetch_needs_retry():
                break

    async def poll_worker(session, match_row, index):
        rng = random.Random(seed * 1009 + index)
        await asyncio.sleep(rng.random() * poll_interval_s)
        match_id = int(match_row["match_id"])
        token = tokens[str(match_row["recipient_id"])]
        state = states[match_id]
        while not stop_event.is_set():
            tick_start = time.monotonic()
            if strategy == "baseline":
                url = f"{base}/api/v1/matches/{match_id}/messages?limit=20"
                try:
                    async with session.get(url, headers={"Authorization": f"Bearer {token}"}) as resp:
                        raw = await resp.read()
                        now_ns = time.monotonic_ns()
                        if in_window(now_ns):
                            stats["poll_requests"] += 1
                            stats["poll_response_bytes"] += len(raw)
                        if resp.status == 200:
                            body = json.loads(raw.decode("utf-8"))
                            state.apply_messages(body.get("items", []), observed_monotonic_ns=now_ns)
                        elif in_window(now_ns):
                            stats["poll_errors"] += 1
                except Exception:
                    if in_window(time.monotonic_ns()):
                        stats["poll_errors"] += 1
            else:
                await fetch_forward(session, match_id, token)
            elapsed = time.monotonic() - tick_start
            await asyncio.sleep(max(0.0, poll_interval_s - elapsed))

    async def sse_worker(session, recipient_id, index):
        token = tokens[str(recipient_id)]
        match_ids = by_recipient[recipient_id]
        url = f"{base}/api/v1/experimental/chat/stream"
        headers = {"Authorization": f"Bearer {token}", "Accept": "text/event-stream"}
        attempt = 0
        while not stop_event.is_set():
            attempt += 1
            parser = ChatSseFrameParser()
            churn_deadline = None
            if reconnect_cfg and (index % max(1, int(round(1.0 / reconnect_cfg["churn_fraction"]))) == (attempt % max(1, int(round(1.0 / reconnect_cfg["churn_fraction"]))))):
                churn_deadline = time.monotonic() + reconnect_cfg["interval_s"]
            try:
                async with session.get(url, headers=headers) as resp:
                    if resp.status != 200:
                        await asyncio.sleep(0.25)
                        continue
                    stats["sse_connections_established"] += 1
                    reconnect_connected_ns = None
                    async for chunk in resp.content.iter_any():
                        if stop_event.is_set():
                            break
                        was_connected = parser.connected
                        events = parser.feed(chunk)
                        if not was_connected and parser.connected and attempt > 1:
                            reconnect_connected_ns = time.monotonic_ns()
                            for mid in match_ids:
                                await fetch_forward(session, mid, token)
                            stats["reconnect_recovery_samples_ms"].append(
                                (time.monotonic_ns() - reconnect_connected_ns) / 1e6
                            )
                        for ev in events:
                            if ev["contains_forbidden_content"]:
                                stats["sse_forbidden_content_frames"] += 1
                            if ev["match_id"] in states and ev["message_id"] is not None:
                                client_hints.append({"match_id": ev["match_id"], "message_id": ev["message_id"]})
                                if states[ev["match_id"]].register_hint(ev["message_id"]):
                                    asyncio.create_task(fetch_forward(session, ev["match_id"], token))
                        if churn_deadline is not None and time.monotonic() >= churn_deadline:
                            break
            except asyncio.CancelledError:
                raise
            except Exception:
                pass
            if not stop_event.is_set():
                stats["sse_reconnects"] += 1
                await asyncio.sleep(0.2)

    async def sender_loop(session):
        if send_rate <= 0:
            return
        rng = random.Random(seed * 7919)
        interval = 1.0 / send_rate
        seq = 0
        while not stop_event.is_set():
            m = matches[rng.randrange(len(matches))]
            seq += 1
            match_id = int(m["match_id"])
            token = tokens[str(m["sender_id"])]
            payload = {"content": f"i11-{seed}-{seq}-" + "x" * 24}
            try:
                async with session.post(
                    f"{base}/api/v1/matches/{match_id}/messages",
                    headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
                    json=payload,
                ) as resp:
                    now_ns = time.monotonic_ns()
                    if resp.status == 201:
                        body = await resp.json()
                        if in_window(now_ns):
                            stats["send_requests"] += 1
                            sent_timestamps_ns[int(body["id"])] = now_ns
                    elif in_window(now_ns):
                        stats["send_errors"] += 1
            except Exception:
                if in_window(time.monotonic_ns()):
                    stats["send_errors"] += 1
            await asyncio.sleep(interval)

    connector = aiohttp.TCPConnector(limit=0, enable_cleanup_closed=True)
    timeout = aiohttp.ClientTimeout(total=None, connect=20, sock_read=None)
    async with aiohttp.ClientSession(connector=connector, timeout=timeout) as session:
        tasks = []
        if strategy in ("baseline", "cursor"):
            for idx, m in enumerate(matches):
                tasks.append(asyncio.create_task(poll_worker(session, m, idx)))
        else:
            for idx, recipient_id in enumerate(sorted(by_recipient)):
                tasks.append(asyncio.create_task(sse_worker(session, recipient_id, idx)))
        sender_task = asyncio.create_task(sender_loop(session)) if send_rate > 0 else None

        await asyncio.sleep(warmup_s)
        if on_measure_start is not None:
            on_measure_start()
        measure_start_ns[0] = time.monotonic_ns()
        await asyncio.sleep(duration_s)
        measure_end_ns[0] = time.monotonic_ns()
        if on_measure_end is not None:
            on_measure_end()
        if sender_task is not None:
            sender_task.cancel()
        await asyncio.sleep(drain_s)
        stop_event.set()
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    all_visible = [ev for st in states.values() for ev in st.visible_events
                   if ev["message_id"] in sent_timestamps_ns]
    visibility_ms = [
        (ev["visible_monotonic_ns"] - sent_timestamps_ns[ev["message_id"]]) / 1e6
        for ev in all_visible
    ]
    committed_rows = [{"message_id": mid} for mid in sent_timestamps_ns]
    audit = reconcile_chat_delivery(committed_rows, all_visible, client_hints=client_hints)
    return {
        "strategy": strategy,
        "measurement_started_monotonic_ns": measure_start_ns[0],
        "measurement_completed_monotonic_ns": measure_end_ns[0],
        "stats": stats,
        "visibility": compute_visibility_metrics(visibility_ms),
        "reconciliation": audit,
        "visible_events": all_visible,
        "client_hints": client_hints,
        "duplicate_http_rows_seen": sum(st.duplicate_http_rows_seen for st in states.values()),
    }
