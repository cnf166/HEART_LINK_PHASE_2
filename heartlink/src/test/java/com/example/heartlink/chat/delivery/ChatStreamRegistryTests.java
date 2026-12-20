package com.example.heartlink.chat.delivery;

import com.example.heartlink.chat.experimental.ChatExperimentConfig;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ChatStreamRegistryTests {

    private static final Instant START = Instant.parse("2026-12-21T00:00:00Z");

    private static ChatDeliveryProperties defaultProps() {
        return new ChatDeliveryProperties(true, 60, 5, 2000, 16, 64, 5000, 15000, 2000);
    }

    @Test
    void fourStalledConnectionsCannotPreventFifthHealthyConnectionFromReceivingEvent() throws Exception {
        MutableClock clock = new MutableClock(START);
        AtomicLong nanos = new AtomicLong(0L);
        ChatStreamRegistry registry = new ChatStreamRegistry(clock, defaultProps(), nanos::get);

        // Open 4 slow connections that complete initial :connected then become backpressured (isReady == false)
        List<FakeChannel> slowChannels = new ArrayList<>();
        for (long userId = 1; userId <= 4; userId++) {
            FakeChannel ch = new FakeChannel(true);
            registry.subscribe(userId, START.plusSeconds(3600), () -> ch);
            ch.triggerWritePossible();
            assertThat(ch.joinedText()).contains(":connected").contains("retry: 3000");
            ch.setReady(false);
            slowChannels.add(ch);
        }

        // Open 5th healthy connection
        FakeChannel healthy = new FakeChannel(true);
        registry.subscribe(5L, START.plusSeconds(3600), () -> healthy);
        healthy.triggerWritePossible();
        healthy.clearWritten();

        // Send hints to all 4 stalled connections (none should block or write while !isReady)
        for (long userId = 1; userId <= 4; userId++) {
            registry.onMessageCommitted(new ChatMessageCommitted(100L + userId, 1000L + userId, 99L, userId));
            slowChannels.get((int) (userId - 1)).runPendingContinuations();
        }
        for (FakeChannel slow : slowChannels) {
            assertThat(slow.closeRequested).isFalse();
            assertThat(slow.joinedText()).doesNotContain("message.created");
        }

        // 5th healthy connection receives its event immediately without any blocking or delay
        registry.onMessageCommitted(new ChatMessageCommitted(500L, 9001L, 99L, 5L));
        healthy.runPendingContinuations();

        assertThat(healthy.joinedText())
                .contains("id: 9001\n")
                .contains("event: message.created\n")
                .contains("data: {\"match_id\":500,\"message_id\":9001}\n\n");
        assertThat(healthy.flushCount).isGreaterThanOrEqualTo(1);

        // Advance monotonic clock past 5000 ms stall timeout -> watchdog evicts all 4 stalled connections, keeps 5th
        nanos.addAndGet(Duration.ofMillis(5001).toNanos());
        registry.heartbeatAndSweep();

        assertThat(registry.evictedStalledCount()).isEqualTo(4);
        assertThat(registry.activeConnectionCount()).isEqualTo(1);
        for (FakeChannel slow : slowChannels) {
            assertThat(slow.closeRequested).isTrue();
            assertThat(slow.lastCompleteWasBackpressured).isTrue();
        }
        // Evicted backpressured sockets stay counted in openSocketCount until container finishes teardown
        assertThat(registry.openSocketCount()).isEqualTo(5);
        for (FakeChannel slow : slowChannels) {
            slow.simulateContainerComplete();
        }
        assertThat(registry.openSocketCount()).isEqualTo(1);
        assertThat(healthy.closeRequested).isFalse();
    }

    @Test
    void concurrentOnWritePossibleDuringIsReadyFalseDoesNotWedgeStream() throws Exception {
        MutableClock clock = new MutableClock(START);
        AtomicLong nanos = new AtomicLong(1_000L);
        ChatStreamRegistry registry = new ChatStreamRegistry(clock, defaultProps(), nanos::get);

        CountDownLatch onWritePossibleLaunched = new CountDownLatch(1);
        CountDownLatch onWritePossibleFinished = new CountDownLatch(1);

        FakeChannel ch = new FakeChannel(true) {
            private boolean injectRaceOnce = false;

            void armRace() {
                this.injectRaceOnce = true;
            }

            @Override
            public boolean isReady() {
                if (injectRaceOnce) {
                    injectRaceOnce = false;
                    // Return false (arming OP_WRITE), and simultaneously fire onWritePossible() from another thread
                    // BEFORE drainNonBlocking() reaches markBackpressured()!
                    setReady(true);
                    Thread poller = new Thread(() -> {
                        onWritePossibleLaunched.countDown();
                        triggerWritePossible();
                        onWritePossibleFinished.countDown();
                    });
                    poller.start();
                    try {
                        onWritePossibleLaunched.await(2, TimeUnit.SECONDS);
                        Thread.sleep(20);
                    } catch (InterruptedException ignored) {
                        Thread.currentThread().interrupt();
                    }
                    return false;
                }
                return super.isReady();
            }
        };

        registry.subscribe(7L, START.plusSeconds(3600), () -> ch);
        ch.triggerWritePossible();
        ch.clearWritten();

        // Trigger race on first hint
        ch.getClass().getDeclaredMethod("armRace").invoke(ch);
        registry.onMessageCommitted(new ChatMessageCommitted(42L, 1001L, 8L, 7L));
        ch.runPendingContinuations();
        assertThat(onWritePossibleFinished.await(5, TimeUnit.SECONDS)).isTrue();
        ch.runPendingContinuations();
        assertThat(ch.joinedText()).contains("{\"match_id\":42,\"message_id\":1001}");

        // Stream MUST NOT be wedged: subsequent hint delivers cleanly
        ch.clearWritten();
        registry.onMessageCommitted(new ChatMessageCommitted(42L, 1002L, 8L, 7L));
        ch.runPendingContinuations();
        assertThat(ch.joinedText()).contains("{\"match_id\":42,\"message_id\":1002}");
    }

    @Test
    void enforcesPerMemberCapWithOldestEvictionAndGlobalCapWithServiceBusy() throws Exception {
        MutableClock clock = new MutableClock(START);
        AtomicLong nanos = new AtomicLong(0L);
        ChatDeliveryProperties props = new ChatDeliveryProperties(
                true, 60, 2, 3, 16, 64, 5000, 15000, 2000);
        ChatStreamRegistry registry = new ChatStreamRegistry(clock, props, nanos::get);

        FakeChannel u1First = new FakeChannel(true);
        FakeChannel u1Second = new FakeChannel(true);
        FakeChannel u2First = new FakeChannel(true);
        registry.subscribe(1L, START.plusSeconds(3600), () -> u1First);
        registry.subscribe(1L, START.plusSeconds(3600), () -> u1Second);
        registry.subscribe(2L, START.plusSeconds(3600), () -> u2First);
        assertThat(registry.activeConnectionCount()).isEqualTo(3);

        // Global cap (3) rejects a distinct 3rd user with ChatStreamCapacityException (503 SERVICE_BUSY)
        assertThatThrownBy(() -> registry.subscribe(3L, START.plusSeconds(3600), () -> new FakeChannel(true)))
                .isInstanceOf(ChatStreamCapacityException.class);
        assertThat(registry.activeConnectionCount()).isEqualTo(3);

        // User 1 reconnecting at their per-user cap (2) evicts their oldest connection even when global cap is full
        FakeChannel u1Third = new FakeChannel(true);
        registry.subscribe(1L, START.plusSeconds(3600), () -> u1Third);

        assertThat(u1First.completed).isTrue();
        assertThat(u1Second.completed).isFalse();
        assertThat(u1Third.completed).isFalse();
        assertThat(u2First.completed).isFalse();
        assertThat(registry.activeConnectionCount()).isEqualTo(3);
        assertThat(registry.evictedCapacityCount()).isEqualTo(1);
    }

    @Test
    void coalescesHintsByMatchIdRetainingHighestMessageIdAndClosesOnPendingOverflow() throws Exception {
        MutableClock clock = new MutableClock(START);
        AtomicLong nanos = new AtomicLong(0L);
        ChatDeliveryProperties props = new ChatDeliveryProperties(
                true, 60, 5, 2000, 16, 2, 5000, 15000, 2000);
        ChatStreamRegistry registry = new ChatStreamRegistry(clock, props, nanos::get);

        FakeChannel ch = new FakeChannel(true);
        registry.subscribe(10L, START.plusSeconds(3600), () -> ch);
        ch.triggerWritePossible();
        ch.clearWritten();
        ch.setReady(false);

        // 5 hints on match 42 coalesce into a single highest message_id (505)
        for (long msgId = 501; msgId <= 505; msgId++) {
            registry.onMessageCommitted(new ChatMessageCommitted(42L, msgId, 20L, 10L));
        }
        // Second distinct match (43) fits within maxPendingMatchesPerConnection=2
        registry.onMessageCommitted(new ChatMessageCommitted(43L, 601L, 21L, 10L));
        assertThat(ch.closeRequested).isFalse();

        // Become writable -> delivers only coalesced match 42 (505) and match 43 (601)
        ch.setReady(true);
        ch.triggerWritePossible();
        ch.runPendingContinuations();
        String output = ch.joinedText();
        assertThat(output).contains("{\"match_id\":42,\"message_id\":505}");
        assertThat(output).contains("{\"match_id\":43,\"message_id\":601}");
        assertThat(output).doesNotContain("501").doesNotContain("502").doesNotContain("503").doesNotContain("504");

        // Now go backpressured and exceed maxPendingMatchesPerConnection (2 -> 3rd distinct match triggers resync close)
        ch.setReady(false);
        registry.onMessageCommitted(new ChatMessageCommitted(101L, 701L, 20L, 10L));
        registry.onMessageCommitted(new ChatMessageCommitted(102L, 702L, 20L, 10L));
        assertThat(ch.closeRequested).isFalse();

        registry.onMessageCommitted(new ChatMessageCommitted(103L, 703L, 20L, 10L));
        assertThat(ch.closeRequested).isTrue();
        assertThat(registry.activeConnectionCount()).isZero();
        assertThat(registry.evictedOverflowCount()).isEqualTo(1);
    }

    @Test
    void writeCallbackRespectsFrameBudgetAndSchedulesContinuation() throws Exception {
        MutableClock clock = new MutableClock(START);
        AtomicLong nanos = new AtomicLong(0L);
        ChatDeliveryProperties props = new ChatDeliveryProperties(
                true, 60, 5, 2000, 2, 64, 5000, 15000, 2000);
        ChatStreamRegistry registry = new ChatStreamRegistry(clock, props, nanos::get);

        FakeChannel ch = new FakeChannel(true);
        registry.subscribe(10L, START.plusSeconds(3600), () -> ch);
        ch.triggerWritePossible();
        ch.clearWritten();
        ch.setReady(false);

        // Queue 5 distinct matches while backpressured
        for (long m = 1; m <= 5; m++) {
            registry.onMessageCommitted(new ChatMessageCommitted(m, 100L + m, 20L, 10L));
        }

        // Single onWritePossible callback writes at most budget=2 frames and schedules continuation
        ch.setReady(true);
        ch.triggerWritePossible();
        assertThat(ch.writtenFrames).hasSize(2);
        assertThat(ch.pendingContinuations).hasSize(1);

        // Run continuations until all 5 frames are written in bounded chunks
        ch.runPendingContinuations();
        assertThat(ch.writtenFrames).hasSize(5);
        assertThat(ch.joinedText())
                .contains("\"match_id\":1")
                .contains("\"match_id\":5");
    }

    @Test
    void notifiesBothSenderAndRecipientStreamsAndClosesExpiredAndShutdownStreams() throws Exception {
        MutableClock clock = new MutableClock(START);
        AtomicLong nanos = new AtomicLong(0L);
        ChatStreamRegistry registry = new ChatStreamRegistry(clock, defaultProps(), nanos::get);

        FakeChannel senderDev1 = new FakeChannel(true);
        FakeChannel senderDev2 = new FakeChannel(true);
        FakeChannel recipient = new FakeChannel(true);
        registry.subscribe(1L, START.plusSeconds(60), () -> senderDev1);
        registry.subscribe(1L, START.plusSeconds(60), () -> senderDev2);
        registry.subscribe(2L, START.plusSeconds(3600), () -> recipient);
        senderDev1.triggerWritePossible();
        senderDev2.triggerWritePossible();
        recipient.triggerWritePossible();
        senderDev1.clearWritten();
        senderDev2.clearWritten();
        recipient.clearWritten();

        registry.onMessageCommitted(new ChatMessageCommitted(77L, 888L, 1L, 2L));
        senderDev1.runPendingContinuations();
        senderDev2.runPendingContinuations();
        recipient.runPendingContinuations();

        for (FakeChannel ch : List.of(senderDev1, senderDev2, recipient)) {
            assertThat(ch.joinedText()).contains("{\"match_id\":77,\"message_id\":888}");
        }

        // Advance clock past user 1's 60s JWT expiration -> user 1's streams close, user 2 remains open
        clock.advance(Duration.ofSeconds(61));
        nanos.addAndGet(Duration.ofSeconds(61).toNanos());
        registry.heartbeatAndSweep();
        assertThat(senderDev1.completed).isTrue();
        assertThat(senderDev2.completed).isTrue();
        assertThat(recipient.completed).isFalse();
        assertThat(registry.activeConnectionCount()).isEqualTo(1);

        // SmartLifecycle stop closes remaining streams and marks running=false
        registry.stop();
        assertThat(registry.isRunning()).isFalse();
        assertThat(recipient.completed).isTrue();
        assertThat(registry.activeConnectionCount()).isZero();
    }

    @Test
    void springStartupFailsFastWhenProductionAndExperimentalSseAreBothEnabled() {
        ApplicationContextRunner runner = new ApplicationContextRunner()
                .withUserConfiguration(ChatExperimentConfig.class, ChatDeliveryConfig.class);

        runner.withPropertyValues(
                "app.chat-delivery.sse-enabled=true",
                "app.chat-experiment.mode=sse"
        ).run(ctx -> {
            assertThat(ctx).hasFailed();
            assertThat(ctx.getStartupFailure())
                    .hasRootCauseInstanceOf(IllegalStateException.class)
                    .hasStackTraceContaining("app.chat-delivery.sse-enabled");
        });

        runner.withPropertyValues(
                "app.chat-delivery.sse-enabled=false",
                "app.chat-experiment.mode=sse"
        ).run(ctx -> assertThat(ctx).hasNotFailed());

        assertThatThrownBy(() -> new ChatDeliveryProperties(true, 0, 5, 2000, 16, 64, 5000, 15000, 2000))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ChatDeliveryProperties(true, 60, 10, 5, 16, 64, 5000, 15000, 2000))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static class FakeChannel implements NonBlockingStreamChannel {
        private volatile boolean ready;
        private Callbacks callbacks;
        private final List<String> writtenFrames = new ArrayList<>();
        private final Deque<Runnable> pendingContinuations = new ArrayDeque<>();
        private int flushCount;
        private boolean closeRequested;
        private boolean completed;
        private boolean lastCompleteWasBackpressured;

        FakeChannel(boolean ready) {
            this.ready = ready;
        }

        @Override
        public void start(Callbacks callbacks, long timeoutMs) {
            this.callbacks = callbacks;
        }

        @Override
        public boolean isReady() {
            return ready;
        }

        @Override
        public void write(byte[] bytes) throws IOException {
            if (!ready) {
                throw new IllegalStateException("Servlet 6 violation: write() called while isReady() == false");
            }
            writtenFrames.add(new String(bytes, StandardCharsets.UTF_8));
        }

        @Override
        public void flush() throws IOException {
            if (!ready) {
                throw new IllegalStateException("Servlet 6 violation: flush() called while isReady() == false");
            }
            flushCount++;
        }

        @Override
        public void complete(boolean backpressured) {
            closeRequested = true;
            lastCompleteWasBackpressured = backpressured;
            if (!backpressured) {
                simulateContainerComplete();
            }
        }

        void simulateContainerComplete() {
            if (!completed) {
                completed = true;
                if (callbacks != null) {
                    callbacks.onComplete();
                }
            }
        }

        @Override
        public void scheduleContinuation(Runnable task) {
            if (!closeRequested && !completed) {
                pendingContinuations.addLast(task);
            }
        }

        void setReady(boolean ready) {
            this.ready = ready;
        }

        void triggerWritePossible() {
            if (callbacks != null && !completed) {
                if (closeRequested) {
                    simulateContainerComplete();
                    return;
                }
                callbacks.onWritePossible();
            }
        }

        void runPendingContinuations() {
            int guard = 0;
            while (!pendingContinuations.isEmpty() && guard++ < 100) {
                pendingContinuations.removeFirst().run();
            }
        }

        void clearWritten() {
            writtenFrames.clear();
            flushCount = 0;
        }

        String joinedText() {
            return String.join("", writtenFrames);
        }
    }

    private static final class MutableClock extends Clock {
        private final AtomicReference<Instant> current;

        MutableClock(Instant initial) {
            this.current = new AtomicReference<>(initial);
        }

        void advance(Duration duration) {
            current.updateAndGet(now -> now.plus(duration));
        }

        @Override
        public ZoneOffset getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(java.time.ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return current.get();
        }
    }
}
