package com.example.heartlink.chat.experimental;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/** Configuration for Issue #11 experimental chat delivery strategies; disabled by default. */
@ConfigurationProperties(prefix = "app.chat-experiment")
public record ChatExperimentProperties(
        @DefaultValue("disabled") Mode mode,
        @DefaultValue("4096") int sseDispatchQueueCapacity,
        @DefaultValue("2") int sseDispatchThreads,
        @DefaultValue("15000") long sseHeartbeatIntervalMs) {

    public ChatExperimentProperties {
        if (mode == null) {
            throw new IllegalArgumentException("app.chat-experiment.mode must not be null");
        }
        if (sseDispatchQueueCapacity < 1) {
            throw new IllegalArgumentException("app.chat-experiment.sse-dispatch-queue-capacity must be >= 1");
        }
        if (sseDispatchThreads < 1) {
            throw new IllegalArgumentException("app.chat-experiment.sse-dispatch-threads must be >= 1");
        }
        if (sseHeartbeatIntervalMs < 1) {
            throw new IllegalArgumentException("app.chat-experiment.sse-heartbeat-interval-ms must be >= 1");
        }
    }

    public enum Mode {
        DISABLED,
        CURSOR,
        SSE
    }
}
