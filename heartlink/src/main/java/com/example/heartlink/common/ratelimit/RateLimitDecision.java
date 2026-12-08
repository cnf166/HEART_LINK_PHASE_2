package com.example.heartlink.common.ratelimit;

/**
 * Outcome of a single rate-limit evaluation.
 *
 * @param allowed           whether the request may proceed
 * @param retryAfterSeconds integer delta-seconds (>= 1) when rejected; 0 when allowed
 */
public record RateLimitDecision(boolean allowed, long retryAfterSeconds) {

    private static final RateLimitDecision ALLOWED = new RateLimitDecision(true, 0L);

    public static RateLimitDecision allow() {
        return ALLOWED;
    }

    public static RateLimitDecision reject(long retryAfterSeconds) {
        return new RateLimitDecision(false, Math.max(1L, retryAfterSeconds));
    }
}
