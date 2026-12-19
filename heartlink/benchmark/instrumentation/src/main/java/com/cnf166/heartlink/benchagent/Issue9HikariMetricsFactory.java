package com.cnf166.heartlink.benchagent;

import org.HdrHistogram.Histogram;
import org.HdrHistogram.Recorder;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.Base64;
import java.util.Arrays;

/** Hikari SPI proxy created in the application's own classloader. */
public final class Issue9HikariMetricsFactory {
    private Issue9HikariMetricsFactory() {}

    public static Object create(ClassLoader hikariLoader) throws ClassNotFoundException {
        Class<?> factory = Class.forName("com.zaxxer.hikari.metrics.MetricsTrackerFactory", false, hikariLoader);
        return Proxy.newProxyInstance(hikariLoader, new Class<?>[]{factory},
                new FactoryHandler(hikariLoader));
    }

    static final class FactoryHandler implements InvocationHandler {
        private final ClassLoader loader;

        FactoryHandler(ClassLoader loader) { this.loader = loader; }

        @Override
        public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
            if (method.getName().equals("create") && args != null && args.length == 2) {
                Class<?> tracker = Class.forName("com.zaxxer.hikari.metrics.IMetricsTracker", false, loader);
                return Proxy.newProxyInstance(loader, new Class<?>[]{tracker},
                        new TrackerHandler(String.valueOf(args[0]), args[1]));
            }
            return objectMethod(proxy, method, args);
        }
    }

    static final class TrackerHandler implements InvocationHandler {
        private final String poolName;
        private final Object poolStats;
        private final Recorder acquisitions = new Recorder(1, 60_000_000_000L, 3);
        private final AtomicLong timeouts = new AtomicLong();
        private final ScheduledExecutorService sampler;

        TrackerHandler(String poolName, Object poolStats) {
            this.poolName = poolName;
            this.poolStats = poolStats;
            sampler = Executors.newSingleThreadScheduledExecutor(task -> {
                Thread thread = new Thread(task, "issue9-hikari-metrics");
                thread.setDaemon(true);
                return thread;
            });
            sampler.scheduleAtFixedRate(this::snapshotAndWrite, 1, 1, TimeUnit.SECONDS);
        }

        @Override
        public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
            switch (method.getName()) {
                case "recordConnectionAcquiredNanos" -> acquisitions.recordValue(Math.max(1, (long) args[0]));
                case "recordConnectionTimeout" -> timeouts.incrementAndGet();
                case "close" -> { sampler.shutdownNow(); snapshotAndWrite(); }
                case "recordConnectionCreatedMillis", "recordConnectionUsageMillis" -> { /* not part of this measurement */ }
                default -> { return objectMethod(proxy, method, args); }
            }
            return null;
        }

        Snapshot snapshotAndWrite() {
            try {
                Histogram histogram = acquisitions.getIntervalHistogram();
                Snapshot snapshot = new Snapshot(histogram.getTotalCount(), percentile(histogram, 50),
                        percentile(histogram, 95), percentile(histogram, 99), timeouts.getAndSet(0),
                        gauge("getActiveConnections"), gauge("getIdleConnections"),
                        gauge("getPendingThreads"), gauge("getTotalConnections"), encode(histogram));
                Issue9AgentSink.writeHikariWindow(poolName, snapshot.count, snapshot.p50, snapshot.p95,
                        snapshot.p99, snapshot.timeouts, snapshot.active, snapshot.idle,
                        snapshot.pending, snapshot.total, snapshot.histogram);
                return snapshot;
            } catch (Throwable error) {
                Issue9AgentSink.instrumentationError("hikari_sample", poolName, error);
                return new Snapshot(0, null, null, null, 0, -1, -1, -1, -1, null);
            }
        }

        private int gauge(String name) throws Exception {
            return (int) poolStats.getClass().getMethod(name).invoke(poolStats);
        }

        private static Long percentile(Histogram histogram, double percentile) {
            return histogram.getTotalCount() == 0 ? null : histogram.getValueAtPercentile(percentile);
        }

        private static String encode(Histogram histogram) {
            ByteBuffer buffer = ByteBuffer.allocate(histogram.getNeededByteBufferCapacity());
            int size = histogram.encodeIntoCompressedByteBuffer(buffer);
            return Base64.getEncoder().encodeToString(Arrays.copyOf(buffer.array(), size));
        }
    }

    record Snapshot(long count, Long p50, Long p95, Long p99, long timeouts,
                    int active, int idle, int pending, int total, String histogram) {}

    private static Object objectMethod(Object proxy, Method method, Object[] args) {
        return switch (method.getName()) {
            case "toString" -> "Issue9BenchmarkMetricsProxy";
            case "hashCode" -> System.identityHashCode(proxy);
            case "equals" -> proxy == (args == null ? null : args[0]);
            default -> null;
        };
    }
}
