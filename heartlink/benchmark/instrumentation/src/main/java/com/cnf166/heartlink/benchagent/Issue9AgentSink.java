package com.cnf166.heartlink.benchagent;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

/** System-classloader bridge shared by benchmark-injected Hikari tracker classes. */
public final class Issue9AgentSink {
    private static volatile Path hikariOutput;
    private static volatile Path sseOutput;
    private static volatile Path runtimeOutput;
    private static final long START_NANOS = System.nanoTime();

    private Issue9AgentSink() {}

    public static void configure() {
        hikariOutput = pathFromEnv("HL_ISSUE9_HIKARI_OUTPUT");
        sseOutput = pathFromEnv("HL_ISSUE9_SSE_EMIT_OUTPUT");
        runtimeOutput = pathFromEnv("HL_ISSUE9_RUNTIME_OUTPUT");
        instrumentationInfo("agent_started", Map.of("hikaricp_expected", "7.0.2",
                "hikari_output", String.valueOf(hikariOutput), "sse_output", String.valueOf(sseOutput),
                "runtime_output", String.valueOf(runtimeOutput)));
        if (hikariOutput == null || sseOutput == null) {
            System.err.println("Issue9 benchmark agent requires HL_ISSUE9_HIKARI_OUTPUT and HL_ISSUE9_SSE_EMIT_OUTPUT");
        }
    }

    public static boolean hikariOutputConfigured() { return hikariOutput != null; }
    public static boolean runtimeOutputConfigured() { return runtimeOutput != null; }

    public static void hikariConfig(String poolName, String version, String versionEvidence,
                                    int maximum, int minimumIdle,
                                    long connectionTimeoutMs, long idleTimeoutMs, long maxLifetimeMs,
                                    boolean registerMbeans) {
        Map<String, Object> record = base("hikari_effective_config");
        record.put("pool_name", poolName);
        record.put("hikaricp_version", version);
        record.put("hikaricp_version_evidence", versionEvidence);
        record.put("maximum_pool_size", maximum);
        record.put("minimum_idle", minimumIdle);
        record.put("connection_timeout_ms", connectionTimeoutMs);
        record.put("idle_timeout_ms", idleTimeoutMs);
        record.put("max_lifetime_ms", maxLifetimeMs);
        record.put("register_mbeans", registerMbeans);
        append(runtimeOutput, record);
    }

    public static void runtimeSetting(String component, String setting, Object value) {
        Map<String, Object> record = base("runtime_setting");
        record.put("component", component);
        record.put("setting", setting);
        record.put("value", value);
        append(runtimeOutput, record);
    }

    private static Path pathFromEnv(String name) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? null : Path.of(value);
    }

    public static void writeHikariWindow(String poolName, long sampleCount,
                                         Object p50, Object p95, Object p99,
                                         long timeoutCount, int active, int idle, int pending, int total,
                                         String compressedHistogram) {
        Map<String, Object> record = base("hikari_window");
        record.put("pool_name", poolName);
        record.put("acquisition_count", sampleCount);
        record.put("acquisition_p50_ns", p50);
        record.put("acquisition_p95_ns", p95);
        record.put("acquisition_p99_ns", p99);
        record.put("acquisition_histogram_hdr_base64", compressedHistogram);
        record.put("acquisition_timeouts", timeoutCount);
        record.put("active_connections", active);
        record.put("idle_connections", idle);
        record.put("pending_threads", pending);
        record.put("total_connections", total);
        append(hikariOutput, record);
    }

    public static void notificationEmit(String notificationId, boolean successful, Throwable failure) {
        Map<String, Object> record = base("notification_emit");
        record.put("notification_id", notificationId);
        record.put("success", successful);
        if (failure != null) record.put("error_type", failure.getClass().getName());
        append(sseOutput, record);
    }

    public static void chatHintEmit(String messageId, boolean successful, Throwable failure) {
        Map<String, Object> record = base("chat_hint_emit");
        record.put("message_id", messageId);
        record.put("success", successful);
        if (failure != null) record.put("error_type", failure.getClass().getName());
        append(sseOutput, record);
    }

    public static void instrumentationError(String stage, String target, Throwable failure) {
        Map<String, Object> record = base("instrumentation_error");
        record.put("stage", stage);
        record.put("target", target);
        record.put("error_type", failure.getClass().getName());
        record.put("error", String.valueOf(failure.getMessage()));
        append(hikariOutput, record);
        append(sseOutput, record);
        System.err.println("Issue9 benchmark instrumentation error at " + stage + " for " + target + ": " + failure);
    }

    public static void instrumentationInfo(String event, Map<String, String> details) {
        Map<String, Object> record = base("instrumentation_info");
        record.put("event", event);
        record.put("details", new HashMap<>(details));
        append(hikariOutput, record);
    }

    private static Map<String, Object> base(String type) {
        Map<String, Object> record = new HashMap<>();
        record.put("type", type);
        record.put("utc", Instant.now().toString());
        record.put("monotonic_elapsed_ns", System.nanoTime() - START_NANOS);
        record.put("monotonic_ns", System.nanoTime());
        return record;
    }

    private static synchronized void append(Path path, Map<String, Object> record) {
        if (path == null) return;
        try {
            Path parent = path.toAbsolutePath().getParent();
            if (parent != null) Files.createDirectories(parent);
            Files.writeString(path, toJson(record) + "\n", StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException error) {
            System.err.println("Issue9 benchmark instrumentation output failed: " + error);
        }
    }

    private static String toJson(Map<String, ?> values) {
        StringBuilder json = new StringBuilder("{");
        boolean first = true;
        for (var entry : values.entrySet()) {
            if (!first) json.append(',');
            first = false;
            json.append('"').append(escape(entry.getKey())).append("\":");
            Object value = entry.getValue();
            if (value == null) json.append("null");
            else if (value instanceof Number || value instanceof Boolean) json.append(value);
            else if (value instanceof Map<?, ?> nested) json.append(toJson((Map<String, ?>) nested));
            else json.append('"').append(escape(String.valueOf(value))).append('"');
        }
        return json.append('}').toString();
    }

    private static String escape(String value) {
        return value.replace("\\", "\\\\").replace("\"", "\\\"")
                .replace("\n", "\\n").replace("\r", "\\r");
    }
}
