package com.example.heartlink.chat.delivery;

import com.example.heartlink.common.error.ApiException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.SmartLifecycle;
import org.springframework.http.HttpStatus;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * Production single-instance per-Member Chat Hint Stream registry built on Servlet 6 non-blocking I/O.
 *
 * <p>Guarantees:
 * <ul>
 *   <li>No blocking {@code SseEmitter} writes and no shared blocking dispatch thread pool.</li>
 *   <li>Writes and flushes occur only when {@link NonBlockingStreamChannel#isReady()} returns {@code true}.</li>
 *   <li>Per-connection hint coalescing by {@code match_id} retaining the highest {@code message_id},
 *       with resync-required connection closure when distinct pending matches exceed the configured bound.</li>
 *   <li>Per-member cap with oldest-connection eviction and global cap rejecting excess with 503 SERVICE_BUSY.</li>
 *   <li>Watchdog eviction for connections backpressured longer than {@code sseSendStallTimeoutMs} or past JWT expiry.</li>
 * </ul>
 */
@Component
@ConditionalOnProperty(prefix = "app.chat-delivery", name = "sse-enabled", havingValue = "true")
public class ChatStreamRegistry implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(ChatStreamRegistry.class);
    private static final byte[] CONNECTED_FRAME = ":connected\nretry: 3000\n\n".getBytes(StandardCharsets.UTF_8);
    private static final byte[] HEARTBEAT_FRAME = ":heartbeat\n\n".getBytes(StandardCharsets.UTF_8);

    private volatile boolean running = true;

    private final Clock clock;
    private final ChatDeliveryProperties properties;
    private final LongSupplier nanoTimeSource;

    private final ReentrantLock capacityLock = new ReentrantLock();
    private final ConcurrentHashMap<Long, Set<Connection>> connections = new ConcurrentHashMap<>();
    private final AtomicInteger activeConnections = new AtomicInteger();
    private final AtomicInteger openSockets = new AtomicInteger();
    private final AtomicLong connectionSequence = new AtomicLong();

    private final AtomicLong evictedCapacityCount = new AtomicLong();
    private final AtomicLong evictedOverflowCount = new AtomicLong();
    private final AtomicLong evictedStalledCount = new AtomicLong();
    private final AtomicLong backpressureTransitions = new AtomicLong();

    @Autowired
    public ChatStreamRegistry(Clock clock, ChatDeliveryProperties properties) {
        this(clock, properties, System::nanoTime);
    }

    ChatStreamRegistry(Clock clock, ChatDeliveryProperties properties, LongSupplier nanoTimeSource) {
        this.clock = clock;
        this.properties = properties;
        this.nanoTimeSource = nanoTimeSource;
    }

    public void subscribe(long userId, Instant expiresAt, Supplier<NonBlockingStreamChannel> channelSupplier)
            throws IOException {
        long timeoutMs = Duration.between(clock.instant(), expiresAt).toMillis();
        if (timeoutMs <= 0) {
            throw new ApiException(HttpStatus.UNAUTHORIZED, "UNAUTHENTICATED", "Access token has expired");
        }

        long nowNanos = nanoTimeSource.getAsLong();
        Connection connection = new Connection(
                userId,
                expiresAt,
                connectionSequence.incrementAndGet(),
                nowNanos);

        NonBlockingStreamChannel channel = channelSupplier.get();
        connection.attachChannel(channel);

        List<Connection> evicted = new ArrayList<>();
        capacityLock.lock();
        try {
            Set<Connection> userSet = connections.computeIfAbsent(userId, ignored -> ConcurrentHashMap.newKeySet());
            int maxPerUser = properties.sseMaxConnectionsPerUser();
            if (userSet.size() >= maxPerUser) {
                int evictCount = userSet.size() - maxPerUser + 1;
                userSet.stream()
                        .sorted(Comparator.comparingLong(Connection::createdSeq))
                        .limit(evictCount)
                        .forEach(evicted::add);
            }

            // Count non-backpressured evicted connections as immediately releasable slots while
            // keeping backpressured sockets counted in openSockets until AsyncListener.onComplete().
            int immediatelyFreed = 0;
            for (Connection old : evicted) {
                if (!old.isBackpressured()) {
                    immediatelyFreed++;
                }
            }

            int projectedOpen = openSockets.get() - immediatelyFreed + 1;
            if (projectedOpen > properties.sseMaxTotalConnections()) {
                throw new ChatStreamCapacityException("Global chat SSE connection limit reached");
            }

            for (Connection old : evicted) {
                if (userSet.remove(old)) {
                    activeConnections.decrementAndGet();
                    evictedCapacityCount.incrementAndGet();
                }
            }
            userSet.add(connection);
            activeConnections.incrementAndGet();
            openSockets.incrementAndGet();
        } finally {
            capacityLock.unlock();
        }

        for (Connection old : evicted) {
            old.closeWithoutRegistryLookup();
        }

        try {
            channel.start(connection.callbacks(), timeoutMs);
        } catch (IOException | RuntimeException failure) {
            removeAndClose(connection);
            connection.releaseOpenSocketSlot();
            throw failure;
        }
    }

    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
    public void onMessageCommitted(ChatMessageCommitted event) {
        notifyUser(event.recipientUserId(), event.matchId(), event.messageId());
        if (event.senderUserId() != null && !event.senderUserId().equals(event.recipientUserId())) {
            notifyUser(event.senderUserId(), event.matchId(), event.messageId());
        }
    }

    @Scheduled(fixedDelayString = "${app.chat-delivery.sse-watchdog-interval-ms:2000}")
    public void heartbeatAndSweep() {
        Instant now = clock.instant();
        long nowNanos = nanoTimeSource.getAsLong();
        long stallLimitNanos = TimeUnit.MILLISECONDS.toNanos(properties.sseSendStallTimeoutMs());
        long heartbeatIntervalNanos = TimeUnit.MILLISECONDS.toNanos(properties.sseHeartbeatIntervalMs());

        for (Set<Connection> userSet : connections.values()) {
            for (Connection connection : userSet) {
                if (!now.isBefore(connection.expiresAt())) {
                    removeAndClose(connection);
                    continue;
                }
                if (connection.isStalledBeyond(nowNanos, stallLimitNanos)) {
                    evictedStalledCount.incrementAndGet();
                    log.debug("Evicting stalled chat SSE connection for user {}", connection.userId());
                    removeAndClose(connection);
                    continue;
                }
                if (connection.shouldSendHeartbeat(nowNanos, heartbeatIntervalNanos)) {
                    connection.enqueueHeartbeat(nowNanos);
                }
            }
        }
    }

    public void shutdown() {
        running = false;
        List<Connection> snapshot = new ArrayList<>();
        capacityLock.lock();
        try {
            connections.values().forEach(snapshot::addAll);
            connections.clear();
            activeConnections.set(0);
        } finally {
            capacityLock.unlock();
        }
        for (Connection connection : snapshot) {
            connection.closeWithoutRegistryLookup();
        }
    }

    @Override
    public void start() {
        running = true;
    }

    @Override
    public void stop() {
        shutdown();
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public int getPhase() {
        // Stop before WebServerGracefulShutdownLifecycle (DEFAULT_PHASE - 1024) so open SSE streams close cleanly.
        return SmartLifecycle.DEFAULT_PHASE - 512;
    }

    public int activeConnectionCount() {
        return activeConnections.get();
    }

    public long evictedCapacityCount() {
        return evictedCapacityCount.get();
    }

    public long evictedOverflowCount() {
        return evictedOverflowCount.get();
    }

    public long evictedStalledCount() {
        return evictedStalledCount.get();
    }

    int openSocketCount() {
        return openSockets.get();
    }

    long backpressureTransitions() {
        return backpressureTransitions.get();
    }

    private void notifyUser(Long userId, Long matchId, Long messageId) {
        if (userId == null) {
            return;
        }
        Set<Connection> clients = connections.get(userId);
        if (clients == null || clients.isEmpty()) {
            return;
        }
        for (Connection connection : clients) {
            connection.enqueueHint(matchId, messageId);
        }
    }

    private void remove(Connection connection) {
        capacityLock.lock();
        try {
            Set<Connection> userSet = connections.get(connection.userId());
            if (userSet != null && userSet.remove(connection)) {
                activeConnections.decrementAndGet();
                if (userSet.isEmpty()) {
                    connections.remove(connection.userId(), userSet);
                }
            }
        } finally {
            capacityLock.unlock();
        }
    }

    private void removeAndClose(Connection connection) {
        remove(connection);
        connection.closeWithoutRegistryLookup();
    }

    private static byte[] formatHintFrame(long matchId, long messageId) {
        String frame = "id: " + messageId + "\n"
                + "event: message.created\n"
                + "data: {\"match_id\":" + matchId + ",\"message_id\":" + messageId + "}\n\n";
        return frame.getBytes(StandardCharsets.UTF_8);
    }

    private final class Connection {
        private final long userId;
        private final Instant expiresAt;
        private final long createdSeq;
        private final AtomicBoolean socketReleased = new AtomicBoolean(false);

        // Lock hierarchy: ioLock -> stateLock (stateLock is always a leaf lock; never holds I/O or capacityLock).
        private final ReentrantLock ioLock = new ReentrantLock();
        private final ReentrantLock stateLock = new ReentrantLock();

        private final LinkedHashMap<Long, Long> pendingByMatch = new LinkedHashMap<>();
        private boolean pendingConnected = true;
        private boolean pendingHeartbeat = false;
        private boolean flushNeeded = false;
        private boolean writeListenerReady = false;
        private boolean awaitingWritePossible = false;
        private boolean drainScheduled = false;
        private boolean draining = false;
        private boolean closed = false;
        private boolean stalled = false;
        private long stalledSinceNanos = 0L;
        private long lastHeartbeatNanos;

        private volatile NonBlockingStreamChannel channel;

        Connection(long userId, Instant expiresAt, long createdSeq, long initialNanos) {
            this.userId = userId;
            this.expiresAt = expiresAt;
            this.createdSeq = createdSeq;
            this.lastHeartbeatNanos = initialNanos;
        }

        long userId() {
            return userId;
        }

        Instant expiresAt() {
            return expiresAt;
        }

        long createdSeq() {
            return createdSeq;
        }

        void attachChannel(NonBlockingStreamChannel channel) {
            this.channel = channel;
        }

        void releaseOpenSocketSlot() {
            if (socketReleased.compareAndSet(false, true)) {
                openSockets.decrementAndGet();
            }
        }

        NonBlockingStreamChannel.Callbacks callbacks() {
            return new NonBlockingStreamChannel.Callbacks() {
                @Override
                public void onWritePossible() {
                    drainNonBlocking(false, true);
                }

                @Override
                public void onError(Throwable error) {
                    log.debug("Closing chat SSE stream on I/O error for user {}", userId, error);
                    removeAndClose(Connection.this);
                    releaseOpenSocketSlot();
                }

                @Override
                public void onComplete() {
                    markClosedOnly();
                    remove(Connection.this);
                    releaseOpenSocketSlot();
                }

                @Override
                public void onTimeout() {
                    removeAndClose(Connection.this);
                    releaseOpenSocketSlot();
                }
            };
        }

        void enqueueHint(long matchId, long messageId) {
            boolean overflow = false;
            boolean shouldSchedule = false;

            stateLock.lock();
            try {
                if (closed) {
                    return;
                }
                Long existing = pendingByMatch.get(matchId);
                if (existing != null) {
                    if (messageId > existing) {
                        pendingByMatch.put(matchId, messageId);
                    }
                } else if (pendingByMatch.size() >= properties.sseMaxPendingMatchesPerConnection()) {
                    overflow = true;
                } else {
                    pendingByMatch.put(matchId, messageId);
                }

                if (!overflow) {
                    shouldSchedule = tryMarkDrainScheduledLocked();
                }
            } finally {
                stateLock.unlock();
            }

            if (overflow) {
                evictedOverflowCount.incrementAndGet();
                log.debug("Closing chat SSE stream for user {} due to pending-work overflow (resync required)", userId);
                removeAndClose(this);
                return;
            }
            if (shouldSchedule) {
                scheduleDrain();
            }
        }

        void enqueueHeartbeat(long nowNanos) {
            boolean shouldSchedule;
            stateLock.lock();
            try {
                if (closed) {
                    return;
                }
                lastHeartbeatNanos = nowNanos;
                pendingHeartbeat = true;
                shouldSchedule = tryMarkDrainScheduledLocked();
            } finally {
                stateLock.unlock();
            }
            if (shouldSchedule) {
                scheduleDrain();
            }
        }

        boolean isBackpressured() {
            stateLock.lock();
            try {
                return awaitingWritePossible;
            } finally {
                stateLock.unlock();
            }
        }

        boolean isStalledBeyond(long nowNanos, long stallLimitNanos) {
            stateLock.lock();
            try {
                return !closed
                        && awaitingWritePossible
                        && stalled
                        && (nowNanos - stalledSinceNanos) > stallLimitNanos;
            } finally {
                stateLock.unlock();
            }
        }

        boolean shouldSendHeartbeat(long nowNanos, long heartbeatIntervalNanos) {
            stateLock.lock();
            try {
                return !closed
                        && writeListenerReady
                        && !awaitingWritePossible
                        && (nowNanos - lastHeartbeatNanos) >= heartbeatIntervalNanos;
            } finally {
                stateLock.unlock();
            }
        }

        private boolean tryMarkDrainScheduledLocked() {
            if (writeListenerReady && !awaitingWritePossible && !draining && !drainScheduled) {
                drainScheduled = true;
                return true;
            }
            return false;
        }

        private void scheduleDrain() {
            NonBlockingStreamChannel ch = this.channel;
            if (ch != null) {
                ch.scheduleContinuation(() -> drainNonBlocking(true, false));
            }
        }

        private void drainNonBlocking(boolean fromContinuation, boolean fromWritePossible) {
            NonBlockingStreamChannel ch = this.channel;
            if (ch == null) {
                return;
            }

            boolean shouldClose = false;
            boolean shouldReschedule = false;

            ioLock.lock();
            try {
                stateLock.lock();
                try {
                    if (fromContinuation) {
                        drainScheduled = false;
                    }
                    if (fromWritePossible) {
                        // Serialized under ioLock so an onWritePossible() callback firing between
                        // isReady()==false and markBackpressured() can never lose its wakeup.
                        writeListenerReady = true;
                        awaitingWritePossible = false;
                        stalled = false;
                    }
                    if (closed) {
                        return;
                    }
                    if (!clock.instant().isBefore(expiresAt)) {
                        shouldClose = true;
                        return;
                    }
                    draining = true;
                } finally {
                    stateLock.unlock();
                }

                try {
                    int budget = properties.sseMaxFramesPerWriteCallback();
                    int written = 0;

                    while (true) {
                        boolean needFlushFirst;
                        stateLock.lock();
                        try {
                            if (closed) {
                                return;
                            }
                            needFlushFirst = flushNeeded;
                        } finally {
                            stateLock.unlock();
                        }

                        if (needFlushFirst) {
                            if (!ch.isReady()) {
                                markBackpressured(false);
                                return;
                            }
                            ch.flush();
                            stateLock.lock();
                            try {
                                flushNeeded = false;
                                stalled = false;
                            } finally {
                                stateLock.unlock();
                            }
                            if (!ch.isReady()) {
                                markBackpressured(false);
                                return;
                            }
                        }

                        if (written >= budget) {
                            break;
                        }

                        stateLock.lock();
                        try {
                            if (closed || !hasPendingWorkLocked()) {
                                break;
                            }
                        } finally {
                            stateLock.unlock();
                        }

                        if (!ch.isReady()) {
                            markBackpressured(false);
                            return;
                        }

                        byte[] nextFrame;
                        stateLock.lock();
                        try {
                            if (closed) {
                                return;
                            }
                            nextFrame = popNextFrameLocked();
                        } finally {
                            stateLock.unlock();
                        }

                        if (nextFrame == null) {
                            break;
                        }

                        ch.write(nextFrame);
                        written++;

                        stateLock.lock();
                        try {
                            stalled = false;
                            lastHeartbeatNanos = nanoTimeSource.getAsLong();
                        } finally {
                            stateLock.unlock();
                        }

                        if (!ch.isReady()) {
                            markBackpressured(true);
                            return;
                        }
                    }

                    if (written > 0) {
                        if (ch.isReady()) {
                            ch.flush();
                            if (!ch.isReady()) {
                                markBackpressured(false);
                                return;
                            }
                        } else {
                            markBackpressured(true);
                            return;
                        }
                    }
                } catch (IOException | IllegalStateException exception) {
                    log.debug("Closing chat SSE stream after write failure for user {}", userId, exception);
                    shouldClose = true;
                } finally {
                    stateLock.lock();
                    try {
                        draining = false;
                        if (!closed && !shouldClose && !awaitingWritePossible
                                && (hasPendingWorkLocked() || flushNeeded) && !drainScheduled) {
                            drainScheduled = true;
                            shouldReschedule = true;
                        }
                    } finally {
                        stateLock.unlock();
                    }
                }
            } finally {
                ioLock.unlock();
            }

            if (shouldClose) {
                removeAndClose(this);
            } else if (shouldReschedule) {
                scheduleDrain();
            }
        }

        private void markBackpressured(boolean requireFlush) {
            stateLock.lock();
            try {
                if (requireFlush) {
                    flushNeeded = true;
                }
                if (!awaitingWritePossible) {
                    backpressureTransitions.incrementAndGet();
                }
                awaitingWritePossible = true;
                if (!stalled) {
                    stalled = true;
                    stalledSinceNanos = nanoTimeSource.getAsLong();
                }
            } finally {
                stateLock.unlock();
            }
        }

        private boolean hasPendingWorkLocked() {
            return pendingConnected || !pendingByMatch.isEmpty() || pendingHeartbeat;
        }

        private byte[] popNextFrameLocked() {
            if (pendingConnected) {
                pendingConnected = false;
                return CONNECTED_FRAME;
            }
            if (!pendingByMatch.isEmpty()) {
                Iterator<Map.Entry<Long, Long>> it = pendingByMatch.entrySet().iterator();
                Map.Entry<Long, Long> entry = it.next();
                it.remove();
                return formatHintFrame(entry.getKey(), entry.getValue());
            }
            if (pendingHeartbeat) {
                pendingHeartbeat = false;
                return HEARTBEAT_FRAME;
            }
            return null;
        }

        private boolean markClosedOnly() {
            stateLock.lock();
            try {
                if (closed) {
                    return false;
                }
                closed = true;
                pendingByMatch.clear();
                pendingConnected = false;
                pendingHeartbeat = false;
                flushNeeded = false;
                return true;
            } finally {
                stateLock.unlock();
            }
        }

        void closeWithoutRegistryLookup() {
            // Serialize complete() with non-blocking write()/flush() so Tomcat AsyncContext.complete()
            // never races with an active ServletOutputStream write on another container thread.
            ioLock.lock();
            try {
                boolean wasBackpressured;
                stateLock.lock();
                try {
                    wasBackpressured = awaitingWritePossible;
                } finally {
                    stateLock.unlock();
                }
                if (!markClosedOnly()) {
                    return;
                }
                NonBlockingStreamChannel ch = this.channel;
                if (ch != null) {
                    ch.complete(wasBackpressured);
                }
            } finally {
                ioLock.unlock();
            }
        }
    }
}
