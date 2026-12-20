package com.example.heartlink.chat.experimental;

import com.example.heartlink.common.error.ApiException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ChatHintStreamTests {

    private ChatHintStream stream;

    @AfterEach
    void tearDown() {
        if (stream != null) {
            stream.shutdown();
        }
    }

    @Test
    void rejectsExpiredTokenAtSubscribeTime() {
        Instant now = Instant.parse("2026-12-20T12:00:00Z");
        stream = new ChatHintStream(Clock.fixed(now, ZoneOffset.UTC),
                new ChatExperimentProperties(ChatExperimentProperties.Mode.SSE, 64, 1, 15000));

        assertThatThrownBy(() -> stream.subscribe(10L, now))
                .isInstanceOf(ApiException.class)
                .satisfies(ex -> assertThat(((ApiException) ex).getStatus()).isEqualTo(HttpStatus.UNAUTHORIZED));
        assertThat(stream.activeConnectionCount()).isZero();
    }

    @Test
    void multiplexesPureHintsAcrossMatchesToRecipientOnlyAndCleansUpOnShutdown() throws Exception {
        Instant now = Instant.parse("2026-12-20T12:00:00Z");
        List<RecordingEmitter> created = new ArrayList<>();
        stream = new ChatHintStream(
                Clock.fixed(now, ZoneOffset.UTC),
                new ChatExperimentProperties(ChatExperimentProperties.Mode.SSE, 64, 1, 15000),
                timeout -> {
                    RecordingEmitter emitter = new RecordingEmitter(timeout);
                    created.add(emitter);
                    return emitter;
                });

        stream.subscribe(2L, now.plusSeconds(300));
        stream.subscribe(3L, now.plusSeconds(300));
        assertThat(stream.activeConnectionCount()).isEqualTo(2);

        stream.onMessageCreated(new MessageCreated(42L, 101L, 2L));
        stream.onMessageCreated(new MessageCreated(99L, 102L, 2L));

        assertThat(created.get(0).awaitEvents(3, 5, TimeUnit.SECONDS)).isTrue();
        String recipientFrames = String.join("\n", created.get(0).frames());
        assertThat(recipientFrames)
                .contains("connected")
                .contains("event:message.created")
                .contains("id:101")
                .contains("id:102")
                .contains("\"match_id\":42")
                .contains("\"message_id\":101")
                .contains("\"match_id\":99")
                .contains("\"message_id\":102")
                .doesNotContain("content")
                .doesNotContain("sender_id");

        // Unrelated user 3 only received its own connect comment, never user 2's hints
        assertThat(created.get(1).frames()).hasSize(1);
        assertThat(String.join("\n", created.get(1).frames())).doesNotContain("message.created");

        stream.onContextClosed();
        assertThat(stream.activeConnectionCount()).isZero();
        assertThat(created.get(0).completed()).isTrue();
        assertThat(created.get(1).completed()).isTrue();
    }

    @Test
    void failingOrExpiredConnectionIsClosedWithoutAffectingOtherDevicesOrCaller() throws Exception {
        AtomicReference<Instant> current = new AtomicReference<>(Instant.parse("2026-12-20T12:00:00Z"));
        Clock mutableClock = new Clock() {
            @Override public ZoneOffset getZone() { return ZoneOffset.UTC; }
            @Override public Clock withZone(java.time.ZoneId zone) { return this; }
            @Override public Instant instant() { return current.get(); }
        };
        List<RecordingEmitter> created = new ArrayList<>();
        stream = new ChatHintStream(
                mutableClock,
                new ChatExperimentProperties(ChatExperimentProperties.Mode.SSE, 64, 1, 15000),
                timeout -> {
                    RecordingEmitter emitter = new RecordingEmitter(timeout);
                    if (created.isEmpty()) {
                        emitter.failAfterFirstSend();
                    }
                    created.add(emitter);
                    return emitter;
                });

        stream.subscribe(2L, current.get().plusSeconds(30));
        stream.subscribe(2L, current.get().plusSeconds(30));
        assertThat(stream.activeConnectionCount()).isEqualTo(2);

        // First emitter fails on send; second emitter still receives hint and broken one is removed
        stream.onMessageCreated(new MessageCreated(42L, 200L, 2L));
        assertThat(created.get(1).awaitEvents(2, 5, TimeUnit.SECONDS)).isTrue();
        assertThat(created.get(0).awaitCompleted(5, TimeUnit.SECONDS)).isTrue();
        assertThat(stream.activeConnectionCount()).isEqualTo(1);

        // Advance past JWT expiry and trigger heartbeat -> remaining connection closes cleanly
        current.set(current.get().plusSeconds(60));
        stream.heartbeat();
        assertThat(created.get(1).awaitCompleted(5, TimeUnit.SECONDS)).isTrue();
        assertThat(stream.activeConnectionCount()).isZero();
    }

    @Test
    void slowBlockedEmitterNeverStallsOnMessageCreatedAndHeartbeatOverflowDoesNotDropHints() throws Exception {
        Instant now = Instant.parse("2026-12-20T12:00:00Z");
        CountDownLatch sendEntered = new CountDownLatch(1);
        CountDownLatch releaseSend = new CountDownLatch(1);
        List<RecordingEmitter> created = new ArrayList<>();
        stream = new ChatHintStream(
                Clock.fixed(now, ZoneOffset.UTC),
                new ChatExperimentProperties(ChatExperimentProperties.Mode.SSE, 1, 1, 15000),
                timeout -> {
                    RecordingEmitter emitter = new RecordingEmitter(timeout);
                    if (created.isEmpty()) {
                        emitter.blockSecondSend(sendEntered, releaseSend);
                    }
                    created.add(emitter);
                    return emitter;
                });

        stream.subscribe(10L, now.plusSeconds(300));
        stream.subscribe(20L, now.plusSeconds(300));

        // Trigger first hint on user 10 -> occupies the single worker thread inside sendNow()
        stream.onMessageCreated(new MessageCreated(1L, 100L, 10L));
        assertThat(sendEntered.await(5, TimeUnit.SECONDS)).isTrue();

        // Fill the 1-slot queue
        stream.onMessageCreated(new MessageCreated(1L, 101L, 10L));

        // Heartbeat while queue is full must NOT block, must NOT increment droppedHintCount,
        // and must NOT evict healthy user 20!
        long t0 = System.nanoTime();
        stream.heartbeat();
        assertThat(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0)).isLessThan(500L);
        assertThat(stream.droppedHintCount()).isZero();

        // Another hint on blocked user 10 overflows queue -> must return immediately without blocking on send lock!
        long t1 = System.nanoTime();
        stream.onMessageCreated(new MessageCreated(1L, 102L, 10L));
        assertThat(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t1)).isLessThan(500L);
        assertThat(stream.droppedHintCount()).isEqualTo(1L);

        // Unblock slow send, wait for queued task to drain, and verify healthy user 20 still receives hints
        releaseSend.countDown();
        assertThat(created.get(0).awaitEvents(3, 5, TimeUnit.SECONDS)).isTrue();
        stream.onMessageCreated(new MessageCreated(2L, 200L, 20L));
        assertThat(created.get(1).awaitEvents(2, 5, TimeUnit.SECONDS)).isTrue();
    }

    @Test
    void concurrentHintsAndHeartbeatsSerializePerConnectionSend() throws Exception {
        Instant now = Instant.parse("2026-12-20T12:00:00Z");
        List<RecordingEmitter> created = new ArrayList<>();
        stream = new ChatHintStream(
                Clock.fixed(now, ZoneOffset.UTC),
                new ChatExperimentProperties(ChatExperimentProperties.Mode.SSE, 256, 4, 15000),
                timeout -> {
                    RecordingEmitter emitter = new RecordingEmitter(timeout);
                    created.add(emitter);
                    return emitter;
                });

        stream.subscribe(5L, now.plusSeconds(300));
        for (int i = 1; i <= 20; i++) {
            stream.onMessageCreated(new MessageCreated(7L, (long) i, 5L));
            if (i % 4 == 0) {
                stream.heartbeat();
            }
        }
        assertThat(created.get(0).awaitEvents(26, 5, TimeUnit.SECONDS)).isTrue();
        assertThat(created.get(0).concurrentOverlapDetected()).isFalse();
    }

    private static final class RecordingEmitter extends SseEmitter {
        private final List<String> frames = new ArrayList<>();
        private final AtomicBoolean completed = new AtomicBoolean(false);
        private final AtomicBoolean inSend = new AtomicBoolean(false);
        private final AtomicBoolean overlapDetected = new AtomicBoolean(false);
        private final CountDownLatch completedLatch = new CountDownLatch(1);
        private volatile boolean failAfterFirst = false;
        private volatile CountDownLatch blockEntered;
        private volatile CountDownLatch blockRelease;
        private int sendCount = 0;

        RecordingEmitter(long timeout) {
            super(timeout);
        }

        void failAfterFirstSend() {
            this.failAfterFirst = true;
        }

        void blockSecondSend(CountDownLatch entered, CountDownLatch release) {
            this.blockEntered = entered;
            this.blockRelease = release;
        }

        @Override
        public void send(SseEventBuilder builder) throws IOException {
            if (!inSend.compareAndSet(false, true)) {
                overlapDetected.set(true);
            }
            try {
                int current;
                synchronized (this) {
                    sendCount++;
                    current = sendCount;
                }
                if (current == 2 && blockEntered != null && blockRelease != null) {
                    blockEntered.countDown();
                    try {
                        blockRelease.await(10, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                if (failAfterFirst && current > 1) {
                    throw new IOException("simulated broken pipe");
                }
                StringBuilder sb = new StringBuilder();
                for (var part : builder.build()) {
                    Object data = part.getData();
                    if (data instanceof String text) {
                        sb.append(text);
                    } else if (data != null) {
                        sb.append(tools.jackson.databind.json.JsonMapper.builder().build().writeValueAsString(data));
                    }
                }
                synchronized (this) {
                    frames.add(sb.toString());
                    notifyAll();
                }
            } finally {
                inSend.set(false);
            }
        }

        boolean concurrentOverlapDetected() {
            return overlapDetected.get();
        }

        @Override
        public synchronized void complete() {
            completed.set(true);
            completedLatch.countDown();
            super.complete();
        }

        synchronized List<String> frames() {
            return List.copyOf(frames);
        }

        boolean completed() {
            return completed.get();
        }

        synchronized boolean awaitEvents(int expected, long timeout, TimeUnit unit) throws InterruptedException {
            long deadline = System.nanoTime() + unit.toNanos(timeout);
            while (frames.size() < expected) {
                long remainingMs = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
                if (remainingMs <= 0) {
                    return false;
                }
                wait(remainingMs);
            }
            return true;
        }

        boolean awaitCompleted(long timeout, TimeUnit unit) throws InterruptedException {
            return completedLatch.await(timeout, unit);
        }
    }
}
