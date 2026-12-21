package com.example.heartlink.chat.delivery;

/** Domain event emitted inside ChatService.send() and delivered strictly AFTER_COMMIT. */
public record ChatMessageCommitted(Long matchId, Long messageId, Long senderUserId, Long recipientUserId) {
}
