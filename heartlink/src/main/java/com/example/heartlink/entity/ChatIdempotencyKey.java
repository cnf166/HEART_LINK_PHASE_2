package com.example.heartlink.entity;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.time.Instant;
import java.util.UUID;

/**
 * Entity: chat_idempotency_keys
 * <p>
 * A client-generated key of a chat send and the message it created, kept for at least 24 hours.
 * Written only by {@link com.example.heartlink.repository.ChatIdempotencyKeyRepository}.
 */
@Entity
@Table(name = "chat_idempotency_keys",
        indexes = @Index(name = "idx_chat_idempotency_keys_created_at", columnList = "created_at"))
@IdClass(ChatIdempotencyKey.Key.class)
@Getter
@NoArgsConstructor
public class ChatIdempotencyKey {

    @Id
    @ManyToOne(fetch = FetchType.LAZY, optional = false)
    @JoinColumn(name = "user_id", nullable = false)
    private User user;

    @Id
    @Column(name = "idempotency_key", nullable = false)
    private UUID idempotencyKey;

    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "message_id")
    private Message message;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    @NoArgsConstructor
    @AllArgsConstructor
    @EqualsAndHashCode
    public static class Key implements Serializable {
        private Long user;
        private UUID idempotencyKey;
    }
}
