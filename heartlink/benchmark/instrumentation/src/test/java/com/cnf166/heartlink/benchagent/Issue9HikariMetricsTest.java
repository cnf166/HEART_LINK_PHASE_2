package com.cnf166.heartlink.benchagent;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.metrics.IMetricsTracker;
import com.zaxxer.hikari.metrics.PoolStats;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.reflect.Field;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class Issue9HikariMetricsTest {
    @TempDir Path temp;

    @Test
    void recordsTimerAndGaugesWithoutChangingPoolSettings() throws Exception {
        HikariConfig config = new HikariConfig();
        int maximum = config.getMaximumPoolSize();
        int minimum = config.getMinimumIdle();
        long connectionTimeout = config.getConnectionTimeout();
        long idleTimeout = config.getIdleTimeout();
        long maxLifetime = config.getMaxLifetime();
        Field output = Issue9AgentSink.class.getDeclaredField("hikariOutput");
        output.setAccessible(true);
        output.set(null, temp.resolve("hikari.jsonl"));
        Field runtimeOutput = Issue9AgentSink.class.getDeclaredField("runtimeOutput");
        runtimeOutput.setAccessible(true);
        runtimeOutput.set(null, temp.resolve("runtime.jsonl"));
        Issue9Agent.installTracker(config);

        PoolStats stats = new PoolStats(0) {
            @Override protected void update() {
                activeConnections = 4;
                idleConnections = 3;
                pendingThreads = 2;
                totalConnections = 7;
            }
        };
        IMetricsTracker tracker = config.getMetricsTrackerFactory().create("test-pool", stats);
        try {
            tracker.recordConnectionAcquiredNanos(100);
            tracker.recordConnectionAcquiredNanos(200);
            tracker.recordConnectionAcquiredNanos(300);
            tracker.recordConnectionTimeout();
            var handler = (Issue9HikariMetricsFactory.TrackerHandler) Proxy.getInvocationHandler(tracker);
            var snapshot = handler.snapshotAndWrite();
            assertEquals(3, snapshot.count());
            assertNotNull(snapshot.p50());
            assertNotNull(snapshot.p95());
            assertNotNull(snapshot.p99());
            assertNotNull(snapshot.histogram());
            assertEquals(1, snapshot.timeouts());
            assertEquals(4, snapshot.active());
            assertEquals(3, snapshot.idle());
            assertEquals(2, snapshot.pending());
            assertEquals(7, snapshot.total());
        } finally {
            tracker.close();
        }

        assertEquals(maximum, config.getMaximumPoolSize());
        assertEquals(minimum, config.getMinimumIdle());
        assertEquals(connectionTimeout, config.getConnectionTimeout());
        assertEquals(idleTimeout, config.getIdleTimeout());
        assertEquals(maxLifetime, config.getMaxLifetime());
        assertTrue(Proxy.isProxyClass(config.getMetricsTrackerFactory().getClass()));
        String outputText = Files.readString(temp.resolve("hikari.jsonl"));
        assertTrue(outputText.contains("acquisition_p95_ns"));
        assertTrue(outputText.contains("active_connections"));
        String runtimeText = Files.readString(temp.resolve("runtime.jsonl"));
        assertTrue(runtimeText.contains("\"hikaricp_version\":\"7.0.2\""));
        assertTrue(runtimeText.contains("hikaricp_version_evidence"));
    }
}
