package com.example.heartlink.common.ratelimit;

import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RateLimitPropertiesTests {

    private static RateLimitProperties.ActionLimit validSwipe() {
        return new RateLimitProperties.ActionLimit(36, Duration.ofSeconds(60), 12, Duration.ofSeconds(10));
    }

    private static RateLimitProperties.ActionLimit validMessage() {
        return new RateLimitProperties.ActionLimit(12, Duration.ofSeconds(60), 6, Duration.ofSeconds(10));
    }

    @Test
    void acceptsValidConfigurationAndMapsActions() {
        var props = new RateLimitProperties(true, 50_000, Duration.ofSeconds(60), validSwipe(), validMessage());
        assertThat(props.forAction(RateLimitAction.SWIPE)).isEqualTo(validSwipe());
        assertThat(props.forAction(RateLimitAction.SEND_MESSAGE)).isEqualTo(validMessage());
    }

    @Test
    void rejectsInvalidMaxKeysAndCleanupInterval() {
        assertThatThrownBy(() -> new RateLimitProperties(true, 0, Duration.ofSeconds(60), validSwipe(), validMessage()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new RateLimitProperties(true, 100, Duration.ZERO, validSwipe(), validMessage()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new RateLimitProperties(true, 100, Duration.ofSeconds(-1), validSwipe(), validMessage()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new RateLimitProperties(true, 100, Duration.ofSeconds(60), null, validMessage()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new RateLimitProperties(true, 100, Duration.ofSeconds(60), validSwipe(), null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rejectsInvalidActionLimitBounds() {
        assertThatThrownBy(() -> new RateLimitProperties.ActionLimit(0, Duration.ofSeconds(60), 1, Duration.ofSeconds(10)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new RateLimitProperties.ActionLimit(10_001, Duration.ofSeconds(60), 10, Duration.ofSeconds(10)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new RateLimitProperties.ActionLimit(12, Duration.ofSeconds(60), 0, Duration.ofSeconds(10)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new RateLimitProperties.ActionLimit(12, Duration.ofSeconds(60), 13, Duration.ofSeconds(10)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new RateLimitProperties.ActionLimit(12, Duration.ZERO, 6, Duration.ofSeconds(10)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new RateLimitProperties.ActionLimit(12, Duration.ofSeconds(60), 6, Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new RateLimitProperties.ActionLimit(12, Duration.ofSeconds(10), 6, Duration.ofSeconds(11)))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
