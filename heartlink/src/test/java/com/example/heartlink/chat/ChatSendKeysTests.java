package com.example.heartlink.chat;

import org.junit.jupiter.api.Test;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

class ChatSendKeysTests {
    final AtomicReference<Instant> now = new AtomicReference<>(Instant.parse("2026-01-01T00:00:00Z"));
    final ChatSendKeys keys = new ChatSendKeys(new Clock() {
        @Override public ZoneId getZone() { return ZoneOffset.UTC; }
        @Override public Clock withZone(ZoneId zone) { return this; }
        @Override public Instant instant() { return now.get(); }
    });

    /** Claims the key in a simulated transaction that attaches {@code messageId} and ends with {@code status}. */
    void send(long user, int key, long messageId, int status) {
        TransactionSynchronizationManager.initSynchronization();
        try {
            assertThat(keys.claim(user, key)).isEmpty();
            keys.attach(user, key, messageId);
            TransactionSynchronizationManager.getSynchronizations().forEach(s -> s.afterCompletion(status));
        } finally {
            TransactionSynchronizationManager.clearSynchronization();
        }
    }

    @Test
    void committedSendIsReplayedWithinTwoMinutesOnly() {
        send(1, 42, 100, TransactionSynchronization.STATUS_COMMITTED);
        now.set(now.get().plus(ChatSendKeys.TTL));
        assertThat(keys.claim(1, 42)).contains(100L);
        now.set(now.get().plusSeconds(1));
        send(1, 42, 101, TransactionSynchronization.STATUS_COMMITTED);
        assertThat(keys.claim(1, 42)).contains(101L);
    }

    @Test
    void rolledBackSendFreesTheKey() {
        send(1, 42, 100, TransactionSynchronization.STATUS_ROLLED_BACK);
        send(1, 42, 101, TransactionSynchronization.STATUS_COMMITTED);
        assertThat(keys.claim(1, 42)).contains(101L);
    }

    @Test
    void keysArePerUser() {
        send(1, 42, 100, TransactionSynchronization.STATUS_COMMITTED);
        send(2, 42, 200, TransactionSynchronization.STATUS_COMMITTED);
        assertThat(keys.claim(1, 42)).contains(100L);
        assertThat(keys.claim(2, 42)).contains(200L);
    }

    @Test
    void purgeKeepsUnexpiredKeys() {
        send(1, 1, 100, TransactionSynchronization.STATUS_COMMITTED);
        now.set(now.get().plusSeconds(90));
        send(1, 2, 200, TransactionSynchronization.STATUS_COMMITTED);
        now.set(now.get().plusSeconds(31));
        keys.purge();
        send(1, 1, 101, TransactionSynchronization.STATUS_COMMITTED);
        assertThat(keys.claim(1, 2)).contains(200L);
    }
}
