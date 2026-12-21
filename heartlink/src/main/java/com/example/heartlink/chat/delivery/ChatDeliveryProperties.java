package com.example.heartlink.chat.delivery;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/** Production configuration for Issue #12 chat delivery (SSE default-off until explicit rollout). */
@ConfigurationProperties(prefix = "app.chat-delivery")
public record ChatDeliveryProperties(
        @DefaultValue("false") boolean sseEnabled,
        @DefaultValue("60") long sseDisabledRetryAfterSeconds,
        @DefaultValue("5") int sseMaxConnectionsPerUser,
        @DefaultValue("2000") int sseMaxTotalConnections,
        @DefaultValue("16") int sseMaxFramesPerWriteCallback,
        @DefaultValue("64") int sseMaxPendingMatchesPerConnection,
        @DefaultValue("5000") long sseSendStallTimeoutMs,
        @DefaultValue("15000") long sseHeartbeatIntervalMs,
        @DefaultValue("2000") long sseWatchdogIntervalMs) {

    public ChatDeliveryProperties {
        if (sseDisabledRetryAfterSeconds < 1) {
            throw new IllegalArgumentException("app.chat-delivery.sse-disabled-retry-after-seconds must be >= 1");
        }
        if (sseMaxConnectionsPerUser < 1) {
            throw new IllegalArgumentException("app.chat-delivery.sse-max-connections-per-user must be >= 1");
        }
        if (sseMaxTotalConnections < 1) {
            throw new IllegalArgumentException("app.chat-delivery.sse-max-total-connections must be >= 1");
        }
        if (sseMaxConnectionsPerUser > sseMaxTotalConnections) {
            throw new IllegalArgumentException(
                    "app.chat-delivery.sse-max-connections-per-user must be <= sse-max-total-connections");
        }
        if (sseMaxFramesPerWriteCallback < 1) {
            throw new IllegalArgumentException("app.chat-delivery.sse-max-frames-per-write-callback must be >= 1");
        }
        if (sseMaxPendingMatchesPerConnection < 1) {
            throw new IllegalArgumentException("app.chat-delivery.sse-max-pending-matches-per-connection must be >= 1");
        }
        if (sseSendStallTimeoutMs < 1) {
            throw new IllegalArgumentException("app.chat-delivery.sse-send-stall-timeout-ms must be >= 1");
        }
        if (sseHeartbeatIntervalMs < 1) {
            throw new IllegalArgumentException("app.chat-delivery.sse-heartbeat-interval-ms must be >= 1");
        }
        if (sseWatchdogIntervalMs < 1) {
            throw new IllegalArgumentException("app.chat-delivery.sse-watchdog-interval-ms must be >= 1");
        }
    }
}
