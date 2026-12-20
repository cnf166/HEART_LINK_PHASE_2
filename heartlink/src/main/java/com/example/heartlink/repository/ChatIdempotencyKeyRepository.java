package com.example.heartlink.repository;

import com.example.heartlink.entity.ChatIdempotencyKey;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

public interface ChatIdempotencyKeyRepository extends JpaRepository<ChatIdempotencyKey, ChatIdempotencyKey.Key> {

    /** Inserts the key without a message; returns 0 when the user already has this key. */
    // ON CONFLICT waits for a concurrent transaction holding the same key, so only one of two racing sends claims it.
    @Modifying
    @Query(value = """
            INSERT INTO chat_idempotency_keys (user_id, idempotency_key, created_at)
            VALUES (:user, :key, :now)
            ON CONFLICT DO NOTHING
            """, nativeQuery = true)
    int claim(@Param("user") Long userId, @Param("key") UUID key, @Param("now") Instant now);

    @Modifying(flushAutomatically = true)
    @Query(value = """
            UPDATE chat_idempotency_keys SET message_id = :message
            WHERE user_id = :user AND idempotency_key = :key
            """, nativeQuery = true)
    void attach(@Param("user") Long userId, @Param("key") UUID key, @Param("message") Long messageId);

    @Query(value = """
            SELECT message_id FROM chat_idempotency_keys WHERE user_id = :user AND idempotency_key = :key
            """, nativeQuery = true)
    Optional<Long> findMessageId(@Param("user") Long userId, @Param("key") UUID key);

    @Modifying
    @Query(value = "DELETE FROM chat_idempotency_keys WHERE created_at < :cutoff", nativeQuery = true)
    int deleteCreatedBefore(@Param("cutoff") Instant cutoff);
}
