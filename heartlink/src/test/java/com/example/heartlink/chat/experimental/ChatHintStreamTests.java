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

    private static final class RecordingEmitter extends SseEmitter {
        private final List<String> frames = new ArrayList<>();
        private final AtomicBoolean completed = new AtomicBoolean(false);
        private final CountDownLatch completedLatch = new CountDownLatch(1);
        private volatile boolean failAfterFirst = false;
        private int sendCount = 0;

        RecordingEmitter(long timeout) {
            super(timeout);
        }

        void failAfterFirstSend() {
            this.failAfterFirst = true;
        }

        @Override
        public synchronized void send(SseEventBuilder builder) throws IOException {
            sendCount++;
            if (failAfterFirst && sendCount > 1) {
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
            frames.add(sb.toString());
            notifyAll();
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
