package com.example.heartlink.chat;

import com.example.heartlink.common.error.ApiException;
import org.springframework.http.HttpStatus;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** Chat send keys of the last 2 minutes per user and the messages they created, held in memory. */
@Component
public class ChatSendKeys {
    static final Duration TTL = Duration.ofMinutes(2);

    private record Key(long userId, int key) {}

    private static final class Entry {
        final Instant createdAt;
        final CompletableFuture<Long> committed = new CompletableFuture<>();
        volatile Long messageId;

        Entry(Instant createdAt) {
            this.createdAt = createdAt;
        }
    }

    private final Map<Key, Entry> entries = new ConcurrentHashMap<>();
    private final Clock clock;

    public ChatSendKeys(Clock clock) {
        this.clock = clock;
    }

    /**
     * Claims the key for the current transaction, or returns the message an earlier send with it committed.
     * Empty means this send holds the key until its transaction ends.
     */
    public Optional<Long> claim(long userId, int key) {
        var k = new Key(userId, key);
        while (true) {
            var now = clock.instant();
            var mine = new Entry(now);
            var held = entries.compute(k, (x, e) -> e == null || expired(e, now) ? mine : e);
            if (held == mine) {
                releaseWithTransaction(k, mine);
                return Optional.empty();
            }
            try {
                return Optional.of(held.committed.get(30, TimeUnit.SECONDS));
            } catch (ExecutionException e) {
                // the earlier send rolled back and released the key: claim it again
            } catch (TimeoutException e) {
                throw new ApiException(HttpStatus.CONFLICT, "IDEMPOTENCY_KEY_IN_PROGRESS",
                        "A send with this idempotency_key is still in progress");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        }
    }

    /** Records the message the current transaction created under its claimed key. */
    public void attach(long userId, int key, long messageId) {
        entries.get(new Key(userId, key)).messageId = messageId;
    }

    /** Removes keys older than the time to live. */
    @Scheduled(fixedDelay = 1, timeUnit = TimeUnit.MINUTES)
    public void purge() {
        var now = clock.instant();
        entries.values().removeIf(e -> expired(e, now) && e.committed.isDone());
    }

    private static boolean expired(Entry e, Instant now) {
        return e.createdAt.plus(TTL).isBefore(now);
    }

    private void releaseWithTransaction(Key k, Entry mine) {
        // a waiting retry may read the message only after commit; a rollback frees the key for the next attempt
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCompletion(int status) {
                if (status == STATUS_COMMITTED && mine.messageId != null) {
                    mine.committed.complete(mine.messageId);
                } else {
                    entries.remove(k, mine);
                    mine.committed.completeExceptionally(new IllegalStateException("send rolled back"));
                }
            }
        });
    }
}
