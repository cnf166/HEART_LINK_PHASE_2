package com.example.heartlink.common.admission;

import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/** A process-local, nonblocking bounded gate for database-backed HTTP work. */
public final class DatabaseAdmission {

    private final int globalLimit;
    private final int swipeLimit;
    private final AtomicInteger globalInFlight = new AtomicInteger();
    private final AtomicInteger swipesInFlight = new AtomicInteger();

    public DatabaseAdmission(int globalLimit, int swipeLimit) {
        if (globalLimit < 1) {
            throw new IllegalArgumentException("globalLimit must be positive");
        }
        if (swipeLimit < 1 || swipeLimit > globalLimit) {
            throw new IllegalArgumentException("swipeLimit must be between 1 and globalLimit");
        }
        this.globalLimit = globalLimit;
        this.swipeLimit = swipeLimit;
    }

    public Optional<Lease> tryAcquire(RequestClass requestClass) {
        Objects.requireNonNull(requestClass, "requestClass must not be null");
        if (!tryIncrement(globalInFlight, globalLimit)) {
            return Optional.empty();
        }
        if (requestClass == RequestClass.SWIPE && !tryIncrement(swipesInFlight, swipeLimit)) {
            globalInFlight.decrementAndGet();
            return Optional.empty();
        }
        return Optional.of(new Lease(this, requestClass));
    }

    private static boolean tryIncrement(AtomicInteger count, int limit) {
        while (true) {
            int current = count.get();
            if (current >= limit) {
                return false;
            }
            if (count.compareAndSet(current, current + 1)) {
                return true;
            }
        }
    }

    private void release(RequestClass requestClass) {
        if (requestClass == RequestClass.SWIPE) {
            swipesInFlight.decrementAndGet();
        }
        globalInFlight.decrementAndGet();
    }

    public enum RequestClass {
        SWIPE,
        OTHER_DATABASE_HTTP
    }

    public static final class Lease implements AutoCloseable {
        private final DatabaseAdmission owner;
        private final RequestClass requestClass;
        private final AtomicBoolean released = new AtomicBoolean();

        private Lease(DatabaseAdmission owner, RequestClass requestClass) {
            this.owner = owner;
            this.requestClass = requestClass;
        }

        @Override
        public void close() {
            if (released.compareAndSet(false, true)) {
                owner.release(requestClass);
            }
        }
    }
}
