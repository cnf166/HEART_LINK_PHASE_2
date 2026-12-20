package com.example.heartlink.common.admission;

import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class DatabaseAdmissionTests {

    @Test
    void concurrentAttemptsNeverExceedGlobalCapacity() throws Exception {
        DatabaseAdmission admission = new DatabaseAdmission(3, 2);
        int attempts = 32;
        var attempted = new CountDownLatch(attempts);
        var release = new CountDownLatch(1);
        var admitted = new AtomicInteger();
        var executor = Executors.newFixedThreadPool(16);
        try {
            for (int index = 0; index < attempts; index++) {
                executor.submit(() -> {
                    var lease = admission.tryAcquire(DatabaseAdmission.RequestClass.OTHER_DATABASE_HTTP);
                    lease.ifPresent(value -> admitted.incrementAndGet());
                    attempted.countDown();
                    if (lease.isPresent()) {
                        try {
                            release.await();
                        } catch (InterruptedException exception) {
                            Thread.currentThread().interrupt();
                        } finally {
                            lease.orElseThrow().close();
                        }
                    }
                });
            }
            assertThat(attempted.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(admitted.get()).isEqualTo(3);
        } finally {
            release.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    void boundsGlobalAndSwipeConcurrencyAndReleasesEachLeaseOnce() {
        DatabaseAdmission admission = new DatabaseAdmission(3, 2);

        var swipeOne = admission.tryAcquire(DatabaseAdmission.RequestClass.SWIPE).orElseThrow();
        var swipeTwo = admission.tryAcquire(DatabaseAdmission.RequestClass.SWIPE).orElseThrow();
        assertThat(admission.tryAcquire(DatabaseAdmission.RequestClass.SWIPE)).isEmpty();

        var otherOne = admission.tryAcquire(DatabaseAdmission.RequestClass.OTHER_DATABASE_HTTP).orElseThrow();
        assertThat(admission.tryAcquire(DatabaseAdmission.RequestClass.OTHER_DATABASE_HTTP)).isEmpty();

        swipeOne.close();
        swipeOne.close();
        var swipeThree = admission.tryAcquire(DatabaseAdmission.RequestClass.SWIPE).orElseThrow();
        swipeThree.close();

        swipeTwo.close();
        otherOne.close();
    }
}
