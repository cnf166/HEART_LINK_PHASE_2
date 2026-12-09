package com.example.heartlink.common.ratelimit;

import com.example.heartlink.common.error.ApiError;
import com.example.heartlink.common.security.CurrentUser;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.method.HandlerMethod;
import org.springframework.web.servlet.HandlerInterceptor;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Objects;

/**
 * Spring MVC enforcement adapter placed after {@code JwtAuthFilter} and before
 * controller deserialization, validation, service execution, and PostgreSQL access.
 */
public class RateLimitInterceptor implements HandlerInterceptor {

    private static final String ERROR_CODE = "RATE_LIMIT_EXCEEDED";
    private static final JsonMapper JSON = JsonMapper.builder().build();

    private final SlidingWindowRateLimiter rateLimiter;

    public RateLimitInterceptor(SlidingWindowRateLimiter rateLimiter) {
        this.rateLimiter = Objects.requireNonNull(rateLimiter, "rateLimiter must not be null");
    }

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler)
            throws IOException {
        RateLimitAction action = resolveAction(handler);
        if (action == null) {
            return true;
        }

        Object attr = request.getAttribute(CurrentUser.ID);
        if (!(attr instanceof Long userId)) {
            throw new IllegalStateException("Authenticated CurrentUser.ID attribute is required before rate limiting");
        }

        RateLimitDecision decision = rateLimiter.tryConsume(userId, action);
        if (decision.allowed()) {
            return true;
        }

        writeTooManyRequests(response, decision.retryAfterSeconds());
        return false;
    }

    private static RateLimitAction resolveAction(Object handler) {
        if (!(handler instanceof HandlerMethod method)) {
            return null;
        }
        RateLimited annotation = method.getMethodAnnotation(RateLimited.class);
        return annotation != null ? annotation.value() : null;
    }

    private static void writeTooManyRequests(HttpServletResponse response, long retryAfterSeconds) throws IOException {
        response.setStatus(HttpStatus.TOO_MANY_REQUESTS.value());
        response.setHeader(HttpHeaders.RETRY_AFTER, Long.toString(retryAfterSeconds));
        response.setContentType(MediaType.APPLICATION_JSON_VALUE);
        response.setCharacterEncoding(StandardCharsets.UTF_8.name());
        ApiError error = ApiError.of(
                ERROR_CODE,
                "Too many requests. Retry after " + retryAfterSeconds + " seconds."
        );
        response.getWriter().write(JSON.writeValueAsString(error));
    }
}
