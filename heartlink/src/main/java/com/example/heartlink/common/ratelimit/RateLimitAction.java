package com.example.heartlink.common.ratelimit;

/**
 * In-scope write actions protected by per-member rate limiting (BR-9, Issue #16 / #17).
 */
public enum RateLimitAction {
    SWIPE,
    SEND_MESSAGE
}
