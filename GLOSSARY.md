# Heartlink

Heartlink is a dating application where members browse profiles, express interest through swipes, form matches on mutual likes, and exchange text messages within active matches.

## Language

**Active Match**:
A match created by a mutual like between two **Members** that has not been cancelled; only its two participants may send or read **Messages** in it.
_Avoid_: Chat room, conversation, thread

**Backward Cursor**:
A **Message Cursor** (the `before` position) used to read **Messages** strictly older than a known **Message** identifier in reverse chronological order.
_Avoid_: Offset, page number, forward cursor

**Cancelled Match**:
A match terminated by either participant; its **Durable Message History** is retained, but no new **Messages** may be sent or read and the pair cannot match again.
_Avoid_: Deleted match, unmatched chat

**Chat Hint Stream**:
A single-instance, per-**Member** live event stream that multiplexes **SSE Hints** across that **Member**'s **Active Matches** while connected, distinct from the match-creation notification stream.
_Avoid_: Existing SSE, notification stream, chat broker

**Client-Visible Deduplication**:
Ensuring each committed **Message** appears at most once in a **Member**'s chat view by merging results on the **Message**'s stable identifier, even when duplicate **SSE Hints** or overlapping reads arrive.
_Avoid_: Server-side replay suppression, idempotency key

**Durable Message History**:
The authoritative, committed sequence of **Messages** for a match stored persistently so it survives disconnects, restarts, and match cancellation.
_Avoid_: Event stream log, transient cache

**Forward Cursor**:
A **Message Cursor** (the `after` position) used to retrieve **Messages** strictly newer than the last observed **Message** identifier in ascending order so gaps close without skipping.
_Avoid_: `before` cursor, polling offset

**Idle Poll**:
A periodic read request issued for an **Active Match** in which no new **Messages** have committed since the **Member**'s previous read.
_Avoid_: Active read, catch-up fetch

**Member**:
A registered person who browses profiles, swipes, forms matches, and exchanges **Messages** within an **Active Match**.
_Avoid_: Account, client, user

**Message**:
An immutable plain-text entry sent by one participant of an **Active Match**, assigned a stable monotonically increasing identifier upon commit to **Durable Message History**.
_Avoid_: Chat event, notification

**Message Cursor**:
A stable **Message** identifier marking a **Member**'s read position within **Durable Message History**, used in either backward or forward direction.
_Avoid_: Offset, page number

**Message Visibility Latency**:
The elapsed time from when a **Message** commits to **Durable Message History** until the receiving **Member**'s client displays that **Message** after **Client-Visible Deduplication**.
_Avoid_: HTTP response time, emit latency

**Reconnect Recovery**:
The catch-up process by which a **Member**'s client restores all committed **Messages** missed during a disconnect from **Durable Message History** via a **Forward Cursor**, achieving zero omissions and zero visible duplicates.
_Avoid_: In-memory replay, event buffering

**SSE Hint**:
An ephemeral, non-durable signal emitted over a **Chat Hint Stream** only after a **Message** commits, carrying match and **Message** identifiers to prompt a **Forward Cursor** read rather than delivering durable message content.
_Avoid_: Durable push, chat payload
