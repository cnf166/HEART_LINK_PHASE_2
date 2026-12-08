package com.example.heartlink.common.ratelimit;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

class SlidingWindowRateLimiterTests {

    private static final long SEC = 1_000_000_000L;

    private RateLimitProperties defaultProperties() {
        return new RateLimitProperties(
                true,
                50_000,
                Duration.ofSeconds(60),
                new RateLimitProperties.ActionLimit(36, Duration.ofSeconds(60), 12, Duration.ofSeconds(10)),
                new RateLimitProperties.ActionLimit(12, Duration.ofSeconds(60), 6, Duration.ofSeconds(10))
        );
    }

    @Test
    void modeledNormalSwipeTrafficHasZeroRejections_RL1a() {
        AtomicLong clock = new AtomicLong(1_000_000L);
        var limiter = new SlidingWindowRateLimiter(defaultProperties(), clock::get);

        int rejected = 0;
        // Window 1: 12 evenly spaced swipes across 60s (1 every 5s)
        for (int i = 0; i < 12; i++) {
            if (!limiter.tryConsume(1L, RateLimitAction.SWIPE).allowed()) {
                rejected++;
            }
            clock.addAndGet(5 * SEC);
        }
        // Window 2: 4-request burst over 10s (1 every 2.5s) + 8 paced swipes
        for (int i = 0; i < 4; i++) {
            if (!limiter.tryConsume(1L, RateLimitAction.SWIPE).allowed()) {
                rejected++;
            }
            clock.addAndGet(2_500_000_000L);
        }
        for (int i = 0; i < 8; i++) {
            if (!limiter.tryConsume(1L, RateLimitAction.SWIPE).allowed()) {
                rejected++;
            }
            clock.addAndGet(6 * SEC);
        }

        assertThat(rejected).isZero();
    }

    @Test
    void modeledNormalMessageTrafficHasZeroRejections_RL1b() {
        AtomicLong clock = new AtomicLong(1_000_000L);
        var limiter = new SlidingWindowRateLimiter(defaultProperties(), clock::get);

        int rejected = 0;
        // Window 1: 4 messages across 60s (1 every 15s)
        for (int i = 0; i < 4; i++) {
            if (!limiter.tryConsume(1L, RateLimitAction.SEND_MESSAGE).allowed()) {
                rejected++;
            }
            clock.addAndGet(15 * SEC);
        }
        // Window 2: 2-message burst in 10s + 2 paced messages
        for (int i = 0; i < 2; i++) {
            if (!limiter.tryConsume(1L, RateLimitAction.SEND_MESSAGE).allowed()) {
                rejected++;
            }
            clock.addAndGet(5 * SEC);
        }
        for (int i = 0; i < 2; i++) {
            if (!limiter.tryConsume(1L, RateLimitAction.SEND_MESSAGE).allowed()) {
                rejected++;
            }
            clock.addAndGet(25 * SEC);
        }

        assertThat(rejected).isZero();
    }

    @Test
    void enforcesSwipeAndMessageBurstBoundariesWithoutMutatingOnReject() {
        AtomicLong clock = new AtomicLong(10 * SEC);
        var limiter = new SlidingWindowRateLimiter(defaultProperties(), clock::get);

        // Swipe burst: 12 allowed, 13th rejected
        for (int i = 0; i < 12; i++) {
            assertThat(limiter.tryConsume(1L, RateLimitAction.SWIPE).allowed()).isTrue();
        }
        RateLimitDecision swipeDenied = limiter.tryConsume(1L, RateLimitAction.SWIPE);
        assertThat(swipeDenied.allowed()).isFalse();
        assertThat(swipeDenied.retryAfterSeconds()).isEqualTo(10L);

        // Retry storm at t+3s must NOT extend lockout beyond original t+10s
        clock.addAndGet(3 * SEC);
        for (int i = 0; i < 10; i++) {
            RateLimitDecision retry = limiter.tryConsume(1L, RateLimitAction.SWIPE);
            assertThat(retry.allowed()).isFalse();
            assertThat(retry.retryAfterSeconds()).isEqualTo(7L);
        }
        clock.addAndGet(7 * SEC);
        assertThat(limiter.tryConsume(1L, RateLimitAction.SWIPE).allowed()).isTrue();

        // Message burst: 6 allowed, 7th rejected
        for (int i = 0; i < 6; i++) {
            assertThat(limiter.tryConsume(2L, RateLimitAction.SEND_MESSAGE).allowed()).isTrue();
        }
        RateLimitDecision msgDenied = limiter.tryConsume(2L, RateLimitAction.SEND_MESSAGE);
        assertThat(msgDenied.allowed()).isFalse();
        assertThat(msgDenied.retryAfterSeconds()).isEqualTo(10L);
    }

    @Test
    void enforcesRollingWindowWithNoFixedWindowBoundaryBypass() {
        AtomicLong clock = new AtomicLong(9 * SEC);
        var limiter = new SlidingWindowRateLimiter(defaultProperties(), clock::get);

        // 12 swipes at t = 9.0s (just before a 10s wall-clock mark)
        for (int i = 0; i < 12; i++) {
            assertThat(limiter.tryConsume(1L, RateLimitAction.SWIPE).allowed()).isTrue();
        }

        // At t = 10.5s (1.5s later), fixed-window would allow another 12; rolling window MUST reject
        clock.set(10_500_000_000L);
        RateLimitDecision denied = limiter.tryConsume(1L, RateLimitAction.SWIPE);
        assertThat(denied.allowed()).isFalse();
        // Remaining wait is 8.5s -> ceil = 9s
        assertThat(denied.retryAfterSeconds()).isEqualTo(9L);

        // At t = 18.999999999s (1ns before expiry), still rejected with Retry-After >= 1
        clock.set(18_999_999_999L);
        RateLimitDecision almost = limiter.tryConsume(1L, RateLimitAction.SWIPE);
        assertThat(almost.allowed()).isFalse();
        assertThat(almost.retryAfterSeconds()).isEqualTo(1L);

        // At exact t = 19.0s (10.0s after 9.0s), allowed
        clock.set(19 * SEC);
        assertThat(limiter.tryConsume(1L, RateLimitAction.SWIPE).allowed()).isTrue();
    }

    @Test
    void enforcesSustainedBoundariesAndMaxRetryAfterWhenBothWindowsExceeded() {
        AtomicLong clock = new AtomicLong(0L);
        var limiter = new SlidingWindowRateLimiter(defaultProperties(), clock::get);

        // Send 3 bursts of 12 swipes at t=0s, t=10s, t=20s -> 36 swipes total within 60s
        for (int burst = 0; burst < 3; burst++) {
            for (int i = 0; i < 12; i++) {
                assertThat(limiter.tryConsume(1L, RateLimitAction.SWIPE).allowed()).isTrue();
            }
            if (burst < 2) {
                clock.addAndGet(10 * SEC);
            }
        }
        // At t=20s: BOTH burst (12 at t=20s -> wait 10s) AND sustained (36 since t=0s -> wait 40s) are exceeded!
        RateLimitDecision bothDenied = limiter.tryConsume(1L, RateLimitAction.SWIPE);
        assertThat(bothDenied.allowed()).isFalse();
        assertThat(bothDenied.retryAfterSeconds()).isEqualTo(40L);

        // Waiting 10s (burst clears) is NOT enough; sustained still requires 30s
        clock.addAndGet(10 * SEC);
        RateLimitDecision stillSustained = limiter.tryConsume(1L, RateLimitAction.SWIPE);
        assertThat(stillSustained.allowed()).isFalse();
        assertThat(stillSustained.retryAfterSeconds()).isEqualTo(30L);

        // Waiting the advertised Retry-After (30s) succeeds (RL-5)
        clock.addAndGet(stillSustained.retryAfterSeconds() * SEC);
        assertThat(limiter.tryConsume(1L, RateLimitAction.SWIPE).allowed()).isTrue();
    }

    @Test
    void enforcesSustainedAndBurstAbuseProfiles_RL2_RL3() {
        AtomicLong clock = new AtomicLong(0L);
        var limiter = new SlidingWindowRateLimiter(defaultProperties(), clock::get);

        // RL-2a: 72 swipes paced across 60s (1 every 0.833s) -> at most 36 accepted
        int acceptedSwipeSustained = 0;
        for (int i = 0; i < 72; i++) {
            if (limiter.tryConsume(10L, RateLimitAction.SWIPE).allowed()) {
                acceptedSwipeSustained++;
            }
            clock.addAndGet(833_333_333L);
        }
        assertThat(acceptedSwipeSustained).isEqualTo(36);

        // RL-2b: 24 messages paced across 60s (1 every 2.5s) -> at most 12 accepted
        clock.set(0L);
        int acceptedMsgSustained = 0;
        for (int i = 0; i < 24; i++) {
            if (limiter.tryConsume(11L, RateLimitAction.SEND_MESSAGE).allowed()) {
                acceptedMsgSustained++;
            }
            clock.addAndGet(2_500_000_000L);
        }
        assertThat(acceptedMsgSustained).isEqualTo(12);

        // RL-3a: 24 swipes in 10s (1 every 0.4s) -> at most 12 accepted
        clock.set(0L);
        int acceptedSwipeBurst = 0;
        for (int i = 0; i < 24; i++) {
            if (limiter.tryConsume(12L, RateLimitAction.SWIPE).allowed()) {
                acceptedSwipeBurst++;
            }
            clock.addAndGet(400_000_000L);
        }
        assertThat(acceptedSwipeBurst).isEqualTo(12);

        // RL-3b: 12 messages in 10s (1 every 0.8s) -> at most 6 accepted
        clock.set(0L);
        int acceptedMsgBurst = 0;
        for (int i = 0; i < 12; i++) {
            if (limiter.tryConsume(13L, RateLimitAction.SEND_MESSAGE).allowed()) {
                acceptedMsgBurst++;
            }
            clock.addAndGet(800_000_000L);
        }
        assertThat(acceptedMsgBurst).isEqualTo(6);
    }

    @Test
    void isolatesUsersAndIsolatesSwipeFromMessage() {
        AtomicLong clock = new AtomicLong(0L);
        var limiter = new SlidingWindowRateLimiter(defaultProperties(), clock::get);

        // Exhaust user 1 SWIPE burst
        for (int i = 0; i < 12; i++) {
            assertThat(limiter.tryConsume(1L, RateLimitAction.SWIPE).allowed()).isTrue();
        }
        assertThat(limiter.tryConsume(1L, RateLimitAction.SWIPE).allowed()).isFalse();

        // User 1 SEND_MESSAGE is completely unaffected
        for (int i = 0; i < 6; i++) {
            assertThat(limiter.tryConsume(1L, RateLimitAction.SEND_MESSAGE).allowed()).isTrue();
        }
        assertThat(limiter.tryConsume(1L, RateLimitAction.SEND_MESSAGE).allowed()).isFalse();

        // User 2 SWIPE & SEND_MESSAGE are completely unaffected
        for (int i = 0; i < 12; i++) {
            assertThat(limiter.tryConsume(2L, RateLimitAction.SWIPE).allowed()).isTrue();
        }
        for (int i = 0; i < 6; i++) {
            assertThat(limiter.tryConsume(2L, RateLimitAction.SEND_MESSAGE).allowed()).isTrue();
        }
    }

    @Test
    void concurrentRequestsAtAndAboveExactLimitNeverExceedQuota() throws Exception {
        AtomicLong clock = new AtomicLong(100 * SEC);
        var limiter = new SlidingWindowRateLimiter(defaultProperties(), clock::get);

        // Exact limit: 12 threads racing on user 1 SWIPE -> all 12 succeed
        int exactAllowed = runConcurrent(12, () -> limiter.tryConsume(1L, RateLimitAction.SWIPE).allowed());
        assertThat(exactAllowed).isEqualTo(12);

        // Exceeding limit: 32 threads racing on user 2 SWIPE -> exactly 12 allowed, 20 rejected
        int exceedingSwipeAllowed = runConcurrent(32, () -> limiter.tryConsume(2L, RateLimitAction.SWIPE).allowed());
        assertThat(exceedingSwipeAllowed).isEqualTo(12);

        // Exceeding limit: 20 threads racing on user 3 SEND_MESSAGE -> exactly 6 allowed, 14 rejected
        int exceedingMsgAllowed = runConcurrent(20, () -> limiter.tryConsume(3L, RateLimitAction.SEND_MESSAGE).allowed());
        assertThat(exceedingMsgAllowed).isEqualTo(6);
    }

    @Test
    void expiresInactiveKeysAndPreservesActiveKeysOnCleanup() {
        AtomicLong clock = new AtomicLong(0L);
        var limiter = new SlidingWindowRateLimiter(defaultProperties(), clock::get);

        assertThat(limiter.tryConsume(1L, RateLimitAction.SWIPE).allowed()).isTrue();
        assertThat(limiter.tryConsume(2L, RateLimitAction.SEND_MESSAGE).allowed()).isTrue();
        assertThat(limiter.trackedKeyCount()).isEqualTo(2);

        // Advance 30s and touch user 2 -> user 1 is 30s old, user 2 is 0s old (both active)
        clock.set(30 * SEC);
        assertThat(limiter.tryConsume(2L, RateLimitAction.SEND_MESSAGE).allowed()).isTrue();
        limiter.evictExpired();
        assertThat(limiter.trackedKeyCount()).isEqualTo(2);

        // Advance to 60s -> user 1 expired (60s old), user 2 still active (30s old)
        clock.set(60 * SEC);
        limiter.evictExpired();
        assertThat(limiter.trackedKeyCount()).isEqualTo(1);

        // Advance to 90s -> user 2 also expired; opportunistic periodic cleanup on a new request reclaims it
        clock.set(125 * SEC);
        assertThat(limiter.tryConsume(3L, RateLimitAction.SWIPE).allowed()).isTrue();
        assertThat(limiter.trackedKeyCount()).isEqualTo(1);
    }

    @Test
    void capacityExhaustionFailsClosedWithoutEvictingActiveKeys() {
        AtomicLong clock = new AtomicLong(0L);
        var props = new RateLimitProperties(
                true,
                2, // maxKeys = 2
                Duration.ofSeconds(60),
                new RateLimitProperties.ActionLimit(36, Duration.ofSeconds(60), 12, Duration.ofSeconds(10)),
                new RateLimitProperties.ActionLimit(12, Duration.ofSeconds(60), 6, Duration.ofSeconds(10))
        );
        var limiter = new SlidingWindowRateLimiter(props, clock::get);

        // Occupy both slots with active keys: user 1 exhausts burst (12 swipes), user 2 takes 1 swipe
        for (int i = 0; i < 12; i++) {
            assertThat(limiter.tryConsume(1L, RateLimitAction.SWIPE).allowed()).isTrue();
        }
        assertThat(limiter.tryConsume(2L, RateLimitAction.SWIPE).allowed()).isTrue();
        assertThat(limiter.trackedKeyCount()).isEqualTo(2);

        // New untracked key (user 3) MUST fail closed with Retry-After=1, NOT evict user 1 or user 2!
        RateLimitDecision capDenied = limiter.tryConsume(3L, RateLimitAction.SWIPE);
        assertThat(capDenied.allowed()).isFalse();
        assertThat(capDenied.retryAfterSeconds()).isEqualTo(1L);
        assertThat(limiter.trackedKeyCount()).isEqualTo(2);

        // Proof active key 1 was NOT evicted to bypass its limit:
        assertThat(limiter.tryConsume(1L, RateLimitAction.SWIPE).allowed()).isFalse();
        // Existing active key 2 still has remaining burst quota:
        assertThat(limiter.tryConsume(2L, RateLimitAction.SWIPE).allowed()).isTrue();

        // Advance >= 60s so keys 1 & 2 expire -> on-demand sweep reclaims slots and user 3 succeeds
        clock.addAndGet(60 * SEC);
        assertThat(limiter.tryConsume(3L, RateLimitAction.SWIPE).allowed()).isTrue();
        assertThat(limiter.trackedKeyCount()).isEqualTo(1);
    }

    @Test
    void concurrentCleanupDuringActiveTrafficPreservesBoundsAndQuotas() throws Exception {
        AtomicLong clock = new AtomicLong(10 * SEC);
        var props = new RateLimitProperties(
                true,
                10,
                Duration.ofSeconds(1),
                new RateLimitProperties.ActionLimit(36, Duration.ofSeconds(60), 12, Duration.ofSeconds(10)),
                new RateLimitProperties.ActionLimit(12, Duration.ofSeconds(60), 6, Duration.ofSeconds(10))
        );
        var limiter = new SlidingWindowRateLimiter(props, clock::get);

        int threads = 16;
        var barrier = new CyclicBarrier(threads);
        try (var pool = Executors.newFixedThreadPool(threads)) {
            List<Future<Integer>> futures = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                final int tid = t;
                futures.add(pool.submit(() -> {
                    barrier.await(5, TimeUnit.SECONDS);
                    int allowed = 0;
                    for (int i = 0; i < 20; i++) {
                        if (tid % 4 == 0) {
                            limiter.evictExpired();
                        }
                        long uid = (tid % 12) + 1L;
                        if (limiter.tryConsume(uid, RateLimitAction.SWIPE).allowed()) {
                            allowed++;
                        }
                    }
                    return allowed;
                }));
            }
            for (Future<Integer> f : futures) {
                f.get(10, TimeUnit.SECONDS);
            }
        }
        assertThat(limiter.trackedKeyCount()).isLessThanOrEqualTo(10);
    }

    @Test
    void freshInstanceResetsCountersOnApplicationRestart() {
        AtomicLong clock = new AtomicLong(0L);
        var props = defaultProperties();
        var beforeRestart = new SlidingWindowRateLimiter(props, clock::get);

        for (int i = 0; i < 12; i++) {
            assertThat(beforeRestart.tryConsume(1L, RateLimitAction.SWIPE).allowed()).isTrue();
        }
        assertThat(beforeRestart.tryConsume(1L, RateLimitAction.SWIPE).allowed()).isFalse();

        // New instance at same timestamp simulates restart -> counters reset
        var afterRestart = new SlidingWindowRateLimiter(props, clock::get);
        assertThat(afterRestart.tryConsume(1L, RateLimitAction.SWIPE).allowed()).isTrue();
    }

    private int runConcurrent(int threads, Callable<Boolean> task) throws Exception {
        var barrier = new CyclicBarrier(threads);
        try (var pool = Executors.newFixedThreadPool(threads)) {
            List<Future<Boolean>> futures = new ArrayList<>(threads);
            for (int i = 0; i < threads; i++) {
                futures.add(pool.submit(() -> {
                    barrier.await(5, TimeUnit.SECONDS);
                    return task.call();
                }));
            }
            int allowed = 0;
            for (Future<Boolean> f : futures) {
                if (f.get(10, TimeUnit.SECONDS)) {
                    allowed++;
                }
            }
            return allowed;
        }
    }
}
