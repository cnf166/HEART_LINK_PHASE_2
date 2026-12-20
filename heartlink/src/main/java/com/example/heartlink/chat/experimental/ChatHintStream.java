package com.example.heartlink.chat.experimental;

import com.example.heartlink.common.error.ApiException;
import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.event.ContextClosedEvent;
import org.springframework.context.event.EventListener;
import org.springframework.http.HttpStatus;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.LongFunction;

/**
 * Experimental Issue #11 single-instance per-member Chat Hint Stream.
 * Emits ephemeral {match_id, message_id} hints strictly after database commit;
 * durable message history remains in PostgreSQL.
 */
@Component
@ConditionalOnProperty(prefix = "app.chat-experiment", name = "mode", havingValue = "sse")
public class ChatHintStream {
    private static final Logger log = LoggerFactory.getLogger(ChatHintStream.class);

    private final ConcurrentHashMap<Long, Set<Connection>> connections = new ConcurrentHashMap<>();
    private final Clock clock;
    private final LongFunction<SseEmitter> emitterFactory;
    private final ThreadPoolExecutor dispatcher;
    private final AtomicLong droppedHints = new AtomicLong();

    @Autowired
    public ChatHintStream(Clock clock, ChatExperimentProperties properties) {
        this(clock, properties, SseEmitter::new);
    }

    ChatHintStream(Clock clock, ChatExperimentProperties properties, LongFunction<SseEmitter> emitterFactory) {
        this.clock = clock;
        this.emitterFactory = emitterFactory;
        AtomicLong threadId = new AtomicLong(1);
        this.dispatcher = new ThreadPoolExecutor(
                properties.sseDispatchThreads(),
                properties.sseDispatchThreads(),
                0L,
                TimeUnit.MILLISECONDS,
                new LinkedBlockingQueue<>(properties.sseDispatchQueueCapacity()),
                runnable -> {
                    Thread thread = new Thread(runnable, "chat-sse-dispatch-" + threadId.getAndIncrement());
                    thread.setDaemon(true);
                    return thread;
                });
    }

    public SseEmitter subscribe(Long userId, Instant expiresAt) {
        long timeout = Duration.between(clock.instant(), expiresAt).toMillis();
        if (timeout <= 0) {
            throw new ApiException(HttpStatus.UNAUTHORIZED, "UNAUTHENTICATED", "Access token has expired");
        }
        SseEmitter emitter = emitterFactory.apply(timeout);
        Connection connection = new Connection(userId, expiresAt, emitter);
        emitter.onCompletion(() -> markClosedAndRemove(connection));
        emitter.onTimeout(() -> close(connection));
        emitter.onError(error -> markClosedAndRemove(connection));
        connections.compute(userId, (id, current) -> {
            Set<Connection> set = current == null ? ConcurrentHashMap.newKeySet() : current;
            set.add(connection);
            return set;
        });
        sendNow(connection, SseEmitter.event().comment("connected").reconnectTime(3000));
        return emitter;
    }

    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
    public void onMessageCreated(MessageCreated event) {
        Set<Connection> clients = connections.get(event.recipientUserId());
        if (clients == null || clients.isEmpty()) {
            return;
        }
        HintPayload payload = new HintPayload(event.matchId(), event.messageId());
        for (Connection connection : clients) {
            if (connection.closed()) {
                continue;
            }
            dispatchHint(connection, () -> sendNow(connection,
                    SseEmitter.event()
                            .id(event.messageId().toString())
                            .name("message.created")
                            .data(payload)));
        }
    }

    @Scheduled(fixedDelayString = "${app.chat-experiment.sse-heartbeat-interval-ms:15000}")
    public void heartbeat() {
        connections.values().forEach(clients -> clients.forEach(connection -> {
            if (!connection.closed()) {
                dispatchHeartbeat(() -> sendNow(connection, SseEmitter.event().comment("heartbeat")));
            }
        }));
    }

    public int activeConnectionCount() {
        return connections.values().stream().mapToInt(Set::size).sum();
    }

    public long droppedHintCount() {
        return droppedHints.get();
    }

    private void dispatchHint(Connection connection, Runnable task) {
        try {
            dispatcher.execute(task);
        } catch (RejectedExecutionException rejected) {
            // Never acquire per-connection send lock on the AFTER_COMMIT HTTP thread.
            droppedHints.incrementAndGet();
            log.debug("Chat SSE dispatch queue full; dropping hint for user {} (PostgreSQL remains durable)",
                    connection.userId());
        }
    }

    private void dispatchHeartbeat(Runnable task) {
        try {
            dispatcher.execute(task);
        } catch (RejectedExecutionException ignored) {
            // Skipping a heartbeat tick under transient saturation must not evict healthy streams
            // or inflate dropped hint counts.
        }
    }

    private void sendNow(Connection connection, SseEmitter.SseEventBuilder event) {
        if (connection.closed()) {
            return;
        }
        connection.lock();
        try {
            if (connection.closed()) {
                return;
            }
            if (!clock.instant().isBefore(connection.expiresAt())) {
                closeLocked(connection);
                return;
            }
            try {
                connection.emitter().send(event);
            } catch (IOException | IllegalStateException exception) {
                log.debug("Closing chat SSE stream for user {}", connection.userId(), exception);
                closeLocked(connection);
            } catch (RuntimeException exception) {
                log.warn("Chat SSE delivery failed for user {}; durable messages remain in PostgreSQL",
                        connection.userId(), exception);
                closeLocked(connection);
            }
        } finally {
            connection.unlock();
        }
    }

    private void remove(Connection connection) {
        connections.computeIfPresent(connection.userId(), (id, clients) -> {
            clients.remove(connection);
            return clients.isEmpty() ? null : clients;
        });
    }

    private void markClosedAndRemove(Connection connection) {
        connection.markClosed();
        remove(connection);
    }

    private void close(Connection connection) {
        if (connection.tryLock()) {
            try {
                closeLocked(connection);
            } finally {
                connection.unlock();
            }
        } else {
            // Another thread holds the send lock; mark closed & unlink without blocking.
            if (connection.markClosed()) {
                remove(connection);
                try {
                    connection.emitter().complete();
                } catch (RuntimeException ignored) {
                    // Emitter may already be completed by servlet container disconnect.
                }
            }
        }
    }

    private void closeLocked(Connection connection) {
        if (connection.markClosed()) {
            remove(connection);
            try {
                connection.emitter().complete();
            } catch (RuntimeException ignored) {
                // Emitter may already be completed by servlet container disconnect.
            }
        }
    }

    @PreDestroy
    public void shutdown() {
        connections.values().forEach(clients -> clients.forEach(this::close));
        dispatcher.shutdownNow();
    }

    @EventListener(ContextClosedEvent.class)
    public void onContextClosed() {
        shutdown();
    }

    private static final class Connection {
        private final Long userId;
        private final Instant expiresAt;
        private final SseEmitter emitter;
        private final AtomicBoolean closed = new AtomicBoolean(false);
        private final ReentrantLock sendLock = new ReentrantLock();

        Connection(Long userId, Instant expiresAt, SseEmitter emitter) {
            this.userId = userId;
            this.expiresAt = expiresAt;
            this.emitter = emitter;
        }

        Long userId() { return userId; }
        Instant expiresAt() { return expiresAt; }
        SseEmitter emitter() { return emitter; }
        boolean closed() { return closed.get(); }
        boolean markClosed() { return closed.compareAndSet(false, true); }
        void lock() { sendLock.lock(); }
        boolean tryLock() { return sendLock.tryLock(); }
        void unlock() { sendLock.unlock(); }
    }

    private record HintPayload(
            @JsonProperty("match_id") Long matchId,
            @JsonProperty("message_id") Long messageId) {
    }
}
