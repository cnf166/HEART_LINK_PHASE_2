package com.example.heartlink.common.ratelimit;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;

/**
 * Configuration for in-memory per-member rate limiting (Phase 2 synthetic demo defaults).
 * Validates all bounds eagerly at startup so misconfiguration fails fast.
 */
@ConfigurationProperties(prefix = "app.rate-limit")
public record RateLimitProperties(
        boolean enabled,
        int maxKeys,
        Duration cleanupInterval,
        ActionLimit swipe,
        ActionLimit message
) {
    static final int MAX_SUSTAINED_LIMIT = 10_000;

    public RateLimitProperties {
        if (maxKeys < 1) {
            throw new IllegalArgumentException("app.rate-limit.max-keys must be >= 1");
        }
        if (cleanupInterval == null || cleanupInterval.isZero() || cleanupInterval.isNegative()) {
            throw new IllegalArgumentException("app.rate-limit.cleanup-interval must be positive");
        }
        if (swipe == null) {
            throw new IllegalArgumentException("app.rate-limit.swipe must not be null");
        }
        if (message == null) {
            throw new IllegalArgumentException("app.rate-limit.message must not be null");
        }
    }

    public ActionLimit forAction(RateLimitAction action) {
        return switch (action) {
            case SWIPE -> swipe;
            case SEND_MESSAGE -> message;
        };
    }

    public record ActionLimit(
            int sustainedLimit,
            Duration sustainedWindow,
            int burstLimit,
            Duration burstWindow
    ) {
        public ActionLimit {
            if (sustainedLimit < 1 || sustainedLimit > MAX_SUSTAINED_LIMIT) {
                throw new IllegalArgumentException(
                        "sustainedLimit must be between 1 and " + MAX_SUSTAINED_LIMIT);
            }
            if (burstLimit < 1 || burstLimit > sustainedLimit) {
                throw new IllegalArgumentException(
                        "burstLimit must be between 1 and sustainedLimit (" + sustainedLimit + ")");
            }
            if (sustainedWindow == null || sustainedWindow.isZero() || sustainedWindow.isNegative()) {
                throw new IllegalArgumentException("sustainedWindow must be positive");
            }
            if (burstWindow == null || burstWindow.isZero() || burstWindow.isNegative()) {
                throw new IllegalArgumentException("burstWindow must be positive");
            }
            if (burstWindow.compareTo(sustainedWindow) > 0) {
                throw new IllegalArgumentException("burstWindow must not exceed sustainedWindow");
            }
        }
    }
}
