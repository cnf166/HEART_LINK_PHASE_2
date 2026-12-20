package com.cnf166.heartlink.benchagent;

import net.bytebuddy.agent.builder.AgentBuilder;
import net.bytebuddy.asm.Advice;
import net.bytebuddy.matcher.ElementMatchers;
import net.bytebuddy.utility.JavaModule;

import java.lang.instrument.Instrumentation;
import java.lang.reflect.Proxy;
import java.util.Enumeration;
import java.util.Map;
import java.util.jar.Manifest;

import static net.bytebuddy.matcher.ElementMatchers.named;

/** Benchmark-only javaagent. It does not change pool settings or application outcomes. */
public final class Issue9Agent {

    private Issue9Agent() {}

    public static void premain(String args, Instrumentation instrumentation) {
        Issue9AgentSink.configure();
        new AgentBuilder.Default()
                .ignore(ElementMatchers.nameStartsWith("net.bytebuddy."))
                .type(named("com.zaxxer.hikari.HikariConfig"))
                .transform((builder, type, loader, module, domain) -> builder.visit(
                        Advice.to(HikariConfigAdvice.class).on(named("validate").and(ElementMatchers.takesArguments(0)))))
                .type(named("org.springframework.web.servlet.mvc.method.annotation.SseEmitter"))
                .transform((builder, type, loader, module, domain) -> builder.visit(
                        Advice.to(SseSendAdvice.class).on(named("send").and(ElementMatchers.takesArguments(1))
                                .and(ElementMatchers.takesArgument(0, named("org.springframework.web.servlet.mvc.method.annotation.SseEmitter$SseEventBuilder"))))))
                .type(named("org.apache.coyote.AbstractProtocol"))
                .transform((builder, type, loader, module, domain) -> builder.visit(
                        Advice.to(TomcatStartAdvice.class).on(named("start").and(ElementMatchers.takesArguments(0)))))
                .with(new AgentBuilder.Listener.Adapter() {
                    @Override
                    public void onError(String typeName, ClassLoader classLoader, JavaModule module,
                                        boolean loaded, Throwable throwable) {
                        Issue9AgentSink.instrumentationError("transform", typeName, throwable);
                    }
                })
                .installOn(instrumentation);
    }

    public static void installTracker(Object config) {
        try {
            ClassLoader loader = config.getClass().getClassLoader();
            Class<?> factoryInterface = Class.forName("com.zaxxer.hikari.metrics.MetricsTrackerFactory", false, loader);
            Object existing = config.getClass().getMethod("getMetricsTrackerFactory").invoke(config);
            if (existing == null) {
                if (!Issue9AgentSink.hikariOutputConfigured()) {
                    throw new IllegalStateException("HL_ISSUE9_HIKARI_OUTPUT is required for acquisition/gauge evidence");
                }
                if (!Issue9AgentSink.runtimeOutputConfigured()) {
                    throw new IllegalStateException("HL_ISSUE9_RUNTIME_OUTPUT is required for effective runtime settings");
                }
                Object factory = Issue9HikariMetricsFactory.create(loader);
                config.getClass().getMethod("setMetricsTrackerFactory", factoryInterface).invoke(config, factory);
                Issue9AgentSink.instrumentationInfo("hikari_tracker_installed", Map.of("classLoader", loader.toString()));
                VersionEvidence hikari = hikariVersion(config.getClass());
                Issue9AgentSink.hikariConfig(String.valueOf(config.getClass().getMethod("getPoolName").invoke(config)),
                        hikari.version(), hikari.source(),
                        number(config, "getMaximumPoolSize").intValue(), number(config, "getMinimumIdle").intValue(),
                        number(config, "getConnectionTimeout").longValue(), number(config, "getIdleTimeout").longValue(),
                        number(config, "getMaxLifetime").longValue(),
                        (boolean) config.getClass().getMethod("isRegisterMbeans").invoke(config));
            } else {
                if (!Proxy.isProxyClass(existing.getClass()) ||
                        !(Proxy.getInvocationHandler(existing) instanceof Issue9HikariMetricsFactory.FactoryHandler)) {
                    throw new IllegalStateException("A Hikari metrics tracker is already configured; refusing to replace it");
                }
            }
        } catch (Throwable error) {
            Issue9AgentSink.instrumentationError("install_hikari_tracker", config.getClass().getName(), error);
        }
    }

    private static Number number(Object target, String getter) throws Exception {
        return (Number) target.getClass().getMethod(getter).invoke(target);
    }

    private static VersionEvidence hikariVersion(Class<?> hikariConfig) throws Exception {
        String implementation = hikariConfig.getPackage().getImplementationVersion();
        if (implementation != null && !implementation.isBlank()) {
            return new VersionEvidence(implementation, "HikariConfig package Implementation-Version");
        }
        Enumeration<java.net.URL> manifests = hikariConfig.getClassLoader().getResources("META-INF/MANIFEST.MF");
        while (manifests.hasMoreElements()) {
            try (var stream = manifests.nextElement().openStream()) {
                Manifest manifest = new Manifest(stream);
                var attrs = manifest.getMainAttributes();
                String name = attrs.getValue("Bundle-Name");
                String symbol = attrs.getValue("Bundle-SymbolicName");
                String version = attrs.getValue("Bundle-Version");
                if (("HikariCP".equals(name) || (symbol != null && symbol.startsWith("com.zaxxer.HikariCP")))
                        && version != null) {
                    return new VersionEvidence(version, "HikariCP runtime manifest Bundle-Version");
                }
            }
        }
        return new VersionEvidence("unresolved", "runtime package and manifests did not expose a version");
    }

    private record VersionEvidence(String version, String source) { }

    public static final class HikariConfigAdvice {
        @Advice.OnMethodExit
        public static void afterValidate(@Advice.This Object config) {
            installTracker(config);
        }
    }

    public static final class SseSendAdvice {
        @Advice.OnMethodEnter
        public static String beforeSend(@Advice.Argument(0) Object eventBuilder) {
            return eventToken(eventBuilder);
        }

        @Advice.OnMethodExit(onThrowable = Throwable.class)
        public static void afterSend(@Advice.Enter String token,
                                     @Advice.Thrown Throwable failure) {
            if (token != null) {
                if (token.startsWith("chat:")) {
                    Issue9AgentSink.chatHintEmit(token.substring(5), failure == null, failure);
                } else {
                    Issue9AgentSink.notificationEmit(token, failure == null, failure);
                }
            }
        }

        public static String eventToken(Object builder) {
            try {
                var field = builder.getClass().getDeclaredField("dataToSend");
                field.setAccessible(true);
                Object items = field.get(builder);
                if (!(items instanceof Iterable<?> iterable)) return null;
                String text = "";
                for (Object item : iterable) {
                    Object value = item.getClass().getMethod("getData").invoke(item);
                    if (value instanceof String part) text += part;
                }
                boolean isMatch = text.contains("event:match.created");
                boolean isChat = !isMatch && text.contains("event:message.created");
                if (!isMatch && !isChat) return null;
                var matcher = java.util.regex.Pattern.compile("(?:^|\\n)id:([0-9]+)(?:\\n|$)").matcher(text);
                if (!matcher.find()) return null;
                return isChat ? "chat:" + matcher.group(1) : matcher.group(1);
            } catch (Throwable ignored) {
                return null;
            }
        }
    }

    public static final class TomcatStartAdvice {
        @Advice.OnMethodExit
        public static void afterStart(@Advice.This Object protocol) {
            for (String[] pair : new String[][]{
                    {"max_threads", "getMaxThreads"},
                    {"max_connections", "getMaxConnections"},
                    {"accept_count", "getAcceptCount"}}) {
                try {
                    Issue9AgentSink.runtimeSetting("tomcat", pair[0],
                            protocol.getClass().getMethod(pair[1]).invoke(protocol));
                } catch (Throwable error) {
                    Issue9AgentSink.instrumentationError("tomcat_runtime_config", pair[1], error);
                }
            }
        }
    }
}
