package com.example.heartlink.chat.experimental;

/** Immutable post-commit chat hint payload; carries IDs only, never durable message content. */
public record MessageCreated(Long matchId, Long messageId, Long recipientUserId) {
}
