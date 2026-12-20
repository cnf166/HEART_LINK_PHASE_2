package com.example.heartlink.common.ratelimit;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.web.servlet.config.annotation.InterceptorRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

import java.util.function.LongSupplier;

/**
 * Wires the in-memory sliding-window rate limiter into Spring MVC.
 * {@link RateLimitProperties} is always bound and validated at startup; when
 * {@code app.rate-limit.enabled=false}, neither the limiter nor the interceptor is instantiated or registered.
 */
@Configuration
@EnableConfigurationProperties(RateLimitProperties.class)
public class RateLimitConfig {

    @Configuration
    @Order(Ordered.LOWEST_PRECEDENCE)
    @ConditionalOnProperty(prefix = "app.rate-limit", name = "enabled", havingValue = "true", matchIfMissing = true)
    static class EnabledRateLimitConfig implements WebMvcConfigurer {

        private final RateLimitInterceptor interceptor;

        EnabledRateLimitConfig(RateLimitInterceptor interceptor) {
            this.interceptor = interceptor;
        }

        @Bean("rateLimitNanoTimeSource")
        @ConditionalOnMissingBean(name = "rateLimitNanoTimeSource")
        static LongSupplier rateLimitNanoTimeSource() {
            return System::nanoTime;
        }

        @Bean
        static SlidingWindowRateLimiter slidingWindowRateLimiter(
                RateLimitProperties properties,
                @Qualifier("rateLimitNanoTimeSource") LongSupplier rateLimitNanoTimeSource
        ) {
            return new SlidingWindowRateLimiter(properties, rateLimitNanoTimeSource);
        }

        @Bean
        static RateLimitInterceptor rateLimitInterceptor(SlidingWindowRateLimiter rateLimiter) {
            return new RateLimitInterceptor(rateLimiter);
        }

        @Override
        public void addInterceptors(InterceptorRegistry registry) {
            registry.addInterceptor(interceptor)
                    .addPathPatterns("/api/v1/swipes", "/api/v1/matches/*/messages");
        }
    }
}
