package com.example.heartlink.common.ratelimit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

/**
 * Exact dual-window (sustained + burst) sliding-window log rate limiter.
 *
 * <p>Uses a fixed-capacity primitive {@code long[]} monotonic-nanosecond ring buffer per
 * {@code (userId, action)} key and per-key {@link ConcurrentHashMap#compute} synchronization
 * (no global lock). Rejected requests do not consume quota. Memory is strictly bounded by
 * {@code maxKeys}; active entries are never silently evicted to bypass limits.
 */
public class SlidingWindowRateLimiter {

    private static final Logger log = LoggerFactory.getLogger(SlidingWindowRateLimiter.class);
    private static final long NANOS_PER_SECOND = 1_000_000_000L;
    private static final long CAPACITY_SWEEP_COOLDOWN_NANOS = NANOS_PER_SECOND;
    private static final long CAPACITY_WARN_INTERVAL_NANOS = 10L * NANOS_PER_SECOND;

    private final RateLimitProperties properties;
    private final LongSupplier nanoTimeSource;
    private final long cleanupIntervalNanos;
    private final ConcurrentHashMap<Key, WindowState> buckets = new ConcurrentHashMap<>();
    private final AtomicInteger activeKeyCount = new AtomicInteger();
    private final AtomicLong lastCleanupNanos;
    private final AtomicLong lastCapacitySweepNanos;
    private final AtomicBoolean cleanupInProgress = new AtomicBoolean();
    private final AtomicLong lastCapacityWarnNanos;

    public SlidingWindowRateLimiter(RateLimitProperties properties, LongSupplier nanoTimeSource) {
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
        this.nanoTimeSource = Objects.requireNonNull(nanoTimeSource, "nanoTimeSource must not be null");
        this.cleanupIntervalNanos = properties.cleanupInterval().toNanos();
        long initNanos = nanoTimeSource.getAsLong();
        this.lastCleanupNanos = new AtomicLong(initNanos);
        this.lastCapacitySweepNanos = new AtomicLong(initNanos - CAPACITY_SWEEP_COOLDOWN_NANOS);
        this.lastCapacityWarnNanos = new AtomicLong(initNanos - CAPACITY_WARN_INTERVAL_NANOS);
    }

    public RateLimitDecision tryConsume(long userId, RateLimitAction action) {
        Objects.requireNonNull(action, "action must not be null");
        maybeRunPeriodicCleanup();

        Key key = new Key(userId, action);
        RateLimitProperties.ActionLimit limit = properties.forAction(action);

        RateLimitDecision firstAttempt = evaluateKey(key, limit);
        if (firstAttempt != null) {
            return firstAttempt;
        }

        // Capacity reached for a brand-new key: run a single-flight, cooldown-throttled sweep
        // outside any map bin lock so concurrent floods cannot cause repeated full-map scans.
        if (tryReclaimExpiredForCapacity()) {
            RateLimitDecision secondAttempt = evaluateKey(key, limit);
            if (secondAttempt != null) {
                return secondAttempt;
            }
        }

        // All maxKeys slots are actively within their sustained window: fail closed without evicting active keys.
        logCapacityExhausted();
        return RateLimitDecision.reject(1L);
    }

    /**
     * Reclaims keys whose entire sustained window has aged out. Safe to call concurrently with {@link #tryConsume}.
     */
    void evictExpired() {
        evictExpired(false);
    }

    int trackedKeyCount() {
        return buckets.size();
    }

    private void evictExpired(boolean stopWhenBelowCapacity) {
        int maxKeys = properties.maxKeys();
        for (Key key : buckets.keySet()) {
            if (stopWhenBelowCapacity && activeKeyCount.get() < maxKeys) {
                return;
            }
            long sustainedWindowNanos = properties.forAction(key.action()).sustainedWindow().toNanos();
            buckets.computeIfPresent(key, (k, state) -> {
                long nowNanos = nanoTimeSource.getAsLong();
                if (state.isExpired(nowNanos, sustainedWindowNanos)) {
                    activeKeyCount.decrementAndGet();
                    return null;
                }
                return state;
            });
        }
    }

    private boolean tryReclaimExpiredForCapacity() {
        long nowNanos = nanoTimeSource.getAsLong();
        if (nowNanos - lastCapacitySweepNanos.get() < CAPACITY_SWEEP_COOLDOWN_NANOS) {
            return false;
        }
        if (!cleanupInProgress.compareAndSet(false, true)) {
            return false;
        }
        try {
            if (nowNanos - lastCapacitySweepNanos.get() < CAPACITY_SWEEP_COOLDOWN_NANOS) {
                return false;
            }
            evictExpired(true);
            lastCapacitySweepNanos.set(nanoTimeSource.getAsLong());
            return activeKeyCount.get() < properties.maxKeys();
        } finally {
            cleanupInProgress.set(false);
        }
    }

    private RateLimitDecision evaluateKey(Key key, RateLimitProperties.ActionLimit limit) {
        long sustainedWindowNanos = limit.sustainedWindow().toNanos();
        long burstWindowNanos = limit.burstWindow().toNanos();
        RateLimitDecision[] outcome = new RateLimitDecision[1];

        buckets.compute(key, (k, existing) -> {
            WindowState state = existing;
            if (state == null) {
                if (!tryReserveKeySlot()) {
                    return null;
                }
                state = new WindowState(limit.sustainedLimit());
            }
            long nowNanos = nanoTimeSource.getAsLong();
            outcome[0] = state.tryConsume(
                    nowNanos,
                    limit.sustainedLimit(),
                    sustainedWindowNanos,
                    limit.burstLimit(),
                    burstWindowNanos
            );
            return state;
        });

        return outcome[0];
    }

    private boolean tryReserveKeySlot() {
        int maxKeys = properties.maxKeys();
        while (true) {
            int current = activeKeyCount.get();
            if (current >= maxKeys) {
                return false;
            }
            if (activeKeyCount.compareAndSet(current, current + 1)) {
                return true;
            }
        }
    }

    private void maybeRunPeriodicCleanup() {
        long nowNanos = nanoTimeSource.getAsLong();
        if (nowNanos - lastCleanupNanos.get() < cleanupIntervalNanos) {
            return;
        }
        if (cleanupInProgress.compareAndSet(false, true)) {
            try {
                if (nowNanos - lastCleanupNanos.get() >= cleanupIntervalNanos) {
                    evictExpired(false);
                    lastCleanupNanos.set(nanoTimeSource.getAsLong());
                }
            } finally {
                cleanupInProgress.set(false);
            }
        }
    }

    private void logCapacityExhausted() {
        long nowNanos = nanoTimeSource.getAsLong();
        long prev = lastCapacityWarnNanos.get();
        if (nowNanos - prev >= CAPACITY_WARN_INTERVAL_NANOS
                && lastCapacityWarnNanos.compareAndSet(prev, nowNanos)) {
            log.warn("Rate limiter reached maxKeys={} with all keys active; rejecting new untracked key with 429",
                    properties.maxKeys());
        }
    }

    private record Key(long userId, RateLimitAction action) { }

    private static final class WindowState {
        private final long[] timestamps;
        private int head;
        private int size;
        private boolean hasTimestamp;
        private long lastTimestampNanos;

        WindowState(int capacity) {
            this.timestamps = new long[capacity];
        }

        boolean isExpired(long nowNanos, long sustainedWindowNanos) {
            return !hasTimestamp || (nowNanos - lastTimestampNanos >= sustainedWindowNanos);
        }

        RateLimitDecision tryConsume(
                long rawNowNanos,
                int sustainedLimit,
                long sustainedWindowNanos,
                int burstLimit,
                long burstWindowNanos
        ) {
            long nowNanos = hasTimestamp && (rawNowNanos - lastTimestampNanos < 0L)
                    ? lastTimestampNanos
                    : rawNowNanos;

            while (size > 0 && nowNanos - timestamps[head] >= sustainedWindowNanos) {
                head = (head + 1) % timestamps.length;
                size--;
            }

            long sustainedWaitNanos = 0L;
            if (size >= sustainedLimit) {
                sustainedWaitNanos = sustainedWindowNanos - (nowNanos - timestamps[head]);
            }

            long burstWaitNanos = 0L;
            if (size >= burstLimit) {
                int burstIdx = (head + size - burstLimit) % timestamps.length;
                long ageNanos = nowNanos - timestamps[burstIdx];
                if (ageNanos < burstWindowNanos) {
                    burstWaitNanos = burstWindowNanos - ageNanos;
                }
            }

            long waitNanos = Math.max(sustainedWaitNanos, burstWaitNanos);
            if (waitNanos > 0L) {
                long retryAfterSeconds = Math.max(1L, (waitNanos + NANOS_PER_SECOND - 1L) / NANOS_PER_SECOND);
                return RateLimitDecision.reject(retryAfterSeconds);
            }

            int tail = (head + size) % timestamps.length;
            timestamps[tail] = nowNanos;
            size++;
            hasTimestamp = true;
            lastTimestampNanos = nowNanos;
            return RateLimitDecision.allow();
        }
    }
}
