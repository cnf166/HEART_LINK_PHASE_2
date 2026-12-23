"""Issue #11 chat delivery client state machine, SSE hint parser, and workload driver."""

import asyncio
import json
import os
import random
import time
import urllib.request

from issue9_metrics import account_requests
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
        """Record an SSE hint; atomically claim fetch slot and return True if caller should fetch."""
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
        self._fetch_in_flight = True
        self._fetch_again = False
        return True

    def begin_fetch(self):
        if self._fetch_in_flight:
            self._fetch_again = True
            return False
        self._fetch_in_flight = True
        self._fetch_again = False
        return True

    def finish_fetch_needs_retry(self):
        retry = self._fetch_again
        self._fetch_again = False
        if not retry:
            self._fetch_in_flight = False
        return retry

    def abort_fetch(self):
        self._fetch_in_flight = False
        self._fetch_again = False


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
            payload={"content": f"sanity-{strategy}-{i}", "idempotency_key": int.from_bytes(os.urandom(4), "big", signed=True)},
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


def _new_op_counter():
    return {
        "scheduled": 0, "started": 0, "completed": 0, "rejected": 0,
        "timed_out": 0, "failed": 0, "dropped": 0, "in_flight": 0, "status_429": 0,
    }


async def run_async_chat_workload(
    *,
    base_url,
    plan,
    matches,
    tokens,
    on_warmup_start=None,
    on_measure_start=None,
    on_measure_end=None,
    api="/api/v1/experimental",
):
    """Execute one Issue #11 chat workload trial using aiohttp across 200 or 1,000 open chats.

    `matches` is a list of dicts: `{"match_id", "sender_id", "recipient_id", "initial_last_seen_id"}`.
    `api` is the prefix of the cursor and stream endpoints: the prototype's, or `/api/v1` for the production ones.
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
    recipients = sorted(by_recipient)

    poll_ops = _new_op_counter()
    send_ops = _new_op_counter()
    stats = {
        "poll_requests": 0,
        "poll_errors": 0,
        "poll_429_count": 0,
        "poll_response_bytes": 0,
        "send_requests": 0,
        "send_errors": 0,
        "send_429_count": 0,
        "sse_connections_established": 0,
        "sse_reconnects": 0,
        "sse_forbidden_content_frames": 0,
        "reconnect_recovery_samples_ms": [],
    }
    # Map committed measurement-window message_id -> send start monotonic ns (strictly <= commit time).
    sent_start_ns = {}
    sent_201_ns = {}
    first_hint_ns = {}
    client_hints = []
    background_tasks = set()
    in_flight_sends = set()
    stop_readers = asyncio.Event()
    stop_sending = asyncio.Event()
    measure_active = [False]
    measure_start_ns = [None]
    measure_end_ns = [None]
    disconnect_events = [asyncio.Event() for _ in recipients]

    def track_task(coro):
        task = asyncio.create_task(coro)
        background_tasks.add(task)
        task.add_done_callback(background_tasks.discard)
        return task

    async def fetch_forward(session, match_id, token, *, already_claimed=False):
        state = states[match_id]
        if not already_claimed and not state.begin_fetch():
            return
        try:
            while True:
                cursor = state.last_seen_id
                while True:
                    url = f"{base}{api}/matches/{match_id}/messages?after={cursor}&limit=50"
                    counted = measure_active[0]
                    if counted:
                        poll_ops["scheduled"] += 1
                        poll_ops["started"] += 1
                    try:
                        async with session.get(url, headers={"Authorization": f"Bearer {token}"}) as resp:
                            raw = await resp.read()
                            now_ns = time.monotonic_ns()
                            if counted:
                                poll_ops["completed"] += 1
                                stats["poll_requests"] += 1
                                stats["poll_response_bytes"] += len(raw)
                            if resp.status != 200:
                                if counted:
                                    poll_ops["rejected"] += 1
                                    stats["poll_errors"] += 1
                                    if resp.status == 429:
                                        poll_ops["status_429"] += 1
                                        stats["poll_429_count"] += 1
                                break
                            body = json.loads(raw.decode("utf-8"))
                            state.apply_messages(body.get("items", []), observed_monotonic_ns=now_ns)
                            if body.get("next_after") is None:
                                break
                            cursor = int(body["next_after"])
                    except asyncio.CancelledError:
                        if counted:
                            poll_ops["failed"] += 1
                        raise
                    except TimeoutError:
                        if counted:
                            poll_ops["timed_out"] += 1
                            stats["poll_errors"] += 1
                        break
                    except Exception:
                        if counted:
                            poll_ops["failed"] += 1
                            stats["poll_errors"] += 1
                        break
                if not state.finish_fetch_needs_retry():
                    break
        except BaseException:
            state.abort_fetch()
            raise

    async def poll_worker(session, match_row, index):
        rng = random.Random(seed * 1009 + index)
        await asyncio.sleep(rng.random() * poll_interval_s)
        match_id = int(match_row["match_id"])
        token = tokens[str(match_row["recipient_id"])]
        state = states[match_id]
        next_tick = time.monotonic()
        while not stop_readers.is_set():
            if strategy == "baseline":
                url = f"{base}/api/v1/matches/{match_id}/messages?limit=20"
                counted = measure_active[0]
                if counted:
                    poll_ops["scheduled"] += 1
                    poll_ops["started"] += 1
                try:
                    async with session.get(url, headers={"Authorization": f"Bearer {token}"}) as resp:
                        raw = await resp.read()
                        now_ns = time.monotonic_ns()
                        if counted:
                            poll_ops["completed"] += 1
                            stats["poll_requests"] += 1
                            stats["poll_response_bytes"] += len(raw)
                        if resp.status == 200:
                            body = json.loads(raw.decode("utf-8"))
                            state.apply_messages(body.get("items", []), observed_monotonic_ns=now_ns)
                        elif counted:
                            poll_ops["rejected"] += 1
                            stats["poll_errors"] += 1
                            if resp.status == 429:
                                poll_ops["status_429"] += 1
                                stats["poll_429_count"] += 1
                except asyncio.CancelledError:
                    if counted:
                        poll_ops["failed"] += 1
                    raise
                except TimeoutError:
                    if counted:
                        poll_ops["timed_out"] += 1
                        stats["poll_errors"] += 1
                except Exception:
                    if counted:
                        poll_ops["failed"] += 1
                        stats["poll_errors"] += 1
            else:
                await fetch_forward(session, match_id, token)
            next_tick += poll_interval_s
            await asyncio.sleep(max(0.0, next_tick - time.monotonic()))

    async def sse_worker(session, recipient_id, index):
        token = tokens[str(recipient_id)]
        match_ids = by_recipient[recipient_id]
        url = f"{base}{api}/chat/stream"
        headers = {"Authorization": f"Bearer {token}", "Accept": "text/event-stream"}
        disc_event = disconnect_events[index]
        attempt = 0
        while not stop_readers.is_set():
            attempt += 1
            disc_event.clear()
            parser = ChatSseFrameParser()
            try:
                async with session.get(url, headers=headers) as resp:
                    if resp.status != 200:
                        await asyncio.sleep(0.15)
                        continue
                    stats["sse_connections_established"] += 1
                    chunk_iter = resp.content.iter_any().__aiter__()
                    while not stop_readers.is_set():
                        next_chunk_task = asyncio.create_task(chunk_iter.__anext__())
                        disc_task = asyncio.create_task(disc_event.wait())
                        stop_task = asyncio.create_task(stop_readers.wait())
                        subtasks = {next_chunk_task, disc_task, stop_task}
                        try:
                            done, pending = await asyncio.wait(
                                subtasks,
                                return_when=asyncio.FIRST_COMPLETED,
                            )
                        except BaseException:
                            for t in subtasks:
                                t.cancel()
                            await asyncio.gather(*subtasks, return_exceptions=True)
                            raise
                        for p in pending:
                            p.cancel()
                        await asyncio.gather(*pending, return_exceptions=True)

                        if stop_task in done or disc_task in done:
                            if next_chunk_task in done and not next_chunk_task.cancelled():
                                next_chunk_task.exception()
                            break
                        try:
                            chunk = next_chunk_task.result()
                        except StopAsyncIteration:
                            break

                        was_connected = parser.connected
                        events = parser.feed(chunk)
                        now_ns = time.monotonic_ns()
                        if not was_connected and parser.connected and attempt > 1:
                            reconnect_connected_ns = now_ns
                            for mid in match_ids:
                                await fetch_forward(session, mid, token)
                            stats["reconnect_recovery_samples_ms"].append(
                                (time.monotonic_ns() - reconnect_connected_ns) / 1e6
                            )
                        for ev in events:
                            if ev["contains_forbidden_content"]:
                                stats["sse_forbidden_content_frames"] += 1
                            if ev["match_id"] in states and ev["message_id"] is not None:
                                mid = ev["message_id"]
                                client_hints.append({
                                    "match_id": ev["match_id"],
                                    "message_id": mid,
                                    "received_monotonic_ns": now_ns,
                                })
                                first_hint_ns.setdefault(mid, now_ns)
                                if states[ev["match_id"]].register_hint(mid):
                                    track_task(fetch_forward(session, ev["match_id"], token, already_claimed=True))
            except asyncio.CancelledError:
                raise
            except Exception:
                pass
            if not stop_readers.is_set():
                stats["sse_reconnects"] += 1
                await asyncio.sleep(0.05)

    async def churn_coordinator():
        if not reconnect_cfg or not recipients:
            return
        interval_s = float(reconnect_cfg["interval_s"])
        slice_size = max(1, int(round(len(recipients) * float(reconnect_cfg["churn_fraction"]))))
        wave = 0
        while not stop_sending.is_set():
            await asyncio.sleep(interval_s)
            if stop_sending.is_set():
                break
            if not measure_active[0]:
                continue
            start_idx = (wave * slice_size) % len(recipients)
            for offset in range(slice_size):
                disconnect_events[(start_idx + offset) % len(recipients)].set()
            wave += 1

    async def send_one(session, match_row, seq, counted):
        match_id = int(match_row["match_id"])
        token = tokens[str(match_row["sender_id"])]
        payload = {"content": f"i11-{seed}-{seq}-" + "x" * 24, "idempotency_key": int.from_bytes(os.urandom(4), "big", signed=True)}
        t_start_ns = time.monotonic_ns()
        if counted:
            send_ops["started"] += 1
        try:
            async with session.post(
                f"{base}/api/v1/matches/{match_id}/messages",
                headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
                json=payload,
            ) as resp:
                t_done_ns = time.monotonic_ns()
                if counted:
                    send_ops["completed"] += 1
                if resp.status == 201:
                    body = await resp.json()
                    if counted:
                        mid = int(body["id"])
                        stats["send_requests"] += 1
                        sent_start_ns[mid] = t_start_ns
                        sent_201_ns[mid] = t_done_ns
                elif counted:
                    send_ops["rejected"] += 1
                    stats["send_errors"] += 1
                    if resp.status == 429:
                        send_ops["status_429"] += 1
                        stats["send_429_count"] += 1
        except TimeoutError:
            if counted:
                send_ops["timed_out"] += 1
                stats["send_errors"] += 1
        except Exception:
            if counted:
                send_ops["failed"] += 1
                stats["send_errors"] += 1

    async def sender_loop(session):
        if send_rate <= 0:
            return
        rng = random.Random(seed * 7919)
        interval = 1.0 / send_rate
        seq = 0
        next_send = time.monotonic()
        while not stop_sending.is_set():
            m = matches[rng.randrange(len(matches))]
            seq += 1
            counted = measure_active[0]
            if counted:
                send_ops["scheduled"] += 1
            task = asyncio.create_task(send_one(session, m, seq, counted))
            in_flight_sends.add(task)
            task.add_done_callback(in_flight_sends.discard)
            next_send += interval
            await asyncio.sleep(max(0.0, next_send - time.monotonic()))

    connector = aiohttp.TCPConnector(limit=0, enable_cleanup_closed=True)
    timeout = aiohttp.ClientTimeout(total=None, connect=20, sock_read=None)
    async with aiohttp.ClientSession(connector=connector, timeout=timeout) as session:
        reader_tasks = []
        if strategy in ("baseline", "cursor"):
            for idx, m in enumerate(matches):
                reader_tasks.append(asyncio.create_task(poll_worker(session, m, idx)))
        else:
            for idx, recipient_id in enumerate(recipients):
                reader_tasks.append(asyncio.create_task(sse_worker(session, recipient_id, idx)))
        sender_task = asyncio.create_task(sender_loop(session)) if send_rate > 0 else None
        churn_task = asyncio.create_task(churn_coordinator()) if reconnect_cfg else None

        if on_warmup_start is not None:
            on_warmup_start()
        if warmup_s > 0:
            await asyncio.sleep(warmup_s)
        # Wait for any warmup sends to finish committing before capturing measurement start_id.
        if in_flight_sends:
            await asyncio.gather(*list(in_flight_sends), return_exceptions=True)

        if on_measure_start is not None:
            on_measure_start()
        measure_start_ns[0] = time.monotonic_ns()
        measure_active[0] = True

        await asyncio.sleep(duration_s)
        measure_active[0] = False
        stop_sending.set()
        if sender_task is not None:
            sender_task.cancel()
            await asyncio.gather(sender_task, return_exceptions=True)
        if churn_task is not None:
            churn_task.cancel()
            await asyncio.gather(churn_task, return_exceptions=True)
        # Drain all measurement-window POSTs before capturing end_id for DB audit.
        if in_flight_sends:
            await asyncio.gather(*list(in_flight_sends), return_exceptions=True)
        measure_end_ns[0] = time.monotonic_ns()
        if on_measure_end is not None:
            on_measure_end()

        await asyncio.sleep(drain_s)
        stop_readers.set()
        for task in reader_tasks:
            task.cancel()
        await asyncio.gather(*reader_tasks, return_exceptions=True)
        if background_tasks:
            await asyncio.gather(*list(background_tasks), return_exceptions=True)

    all_visible = [ev for st in states.values() for ev in st.visible_events
                   if ev["message_id"] in sent_start_ns]
    visibility_ms = [
        (ev["visible_monotonic_ns"] - sent_start_ns[ev["message_id"]]) / 1e6
        for ev in all_visible
    ]
    send_to_hint_ms = []
    hint_to_visible_ms = []
    for ev in all_visible:
        mid = ev["message_id"]
        if mid in first_hint_ns:
            send_to_hint_ms.append(max(0.0, (first_hint_ns[mid] - sent_start_ns[mid]) / 1e6))
            hint_to_visible_ms.append(max(0.0, (ev["visible_monotonic_ns"] - first_hint_ns[mid]) / 1e6))

    committed_rows = [{"message_id": mid} for mid in sent_start_ns]
    audit = reconcile_chat_delivery(committed_rows, all_visible, client_hints=client_hints)
    chat_accounting = {
        "chat_reads": account_requests(**{k: v for k, v in poll_ops.items() if k != "status_429"}),
        "chat_sends": account_requests(**{k: v for k, v in send_ops.items() if k != "status_429"}),
    }
    return {
        "strategy": strategy,
        "measurement_started_monotonic_ns": measure_start_ns[0],
        "measurement_completed_monotonic_ns": measure_end_ns[0],
        "sent_message_ids": sorted(sent_start_ns),
        "stats": stats,
        "chat_request_accounting": chat_accounting,
        "visibility": compute_visibility_metrics(visibility_ms),
        "stage_latencies_ms": {
            "send_to_hint": compute_visibility_metrics(send_to_hint_ms),
            "hint_to_visible": compute_visibility_metrics(hint_to_visible_ms),
            "send_to_visible": compute_visibility_metrics(visibility_ms),
        },
        "reconciliation": audit,
        "visible_events": all_visible,
        "client_hints": client_hints,
        "duplicate_http_rows_seen": sum(st.duplicate_http_rows_seen for st in states.values()),
    }
