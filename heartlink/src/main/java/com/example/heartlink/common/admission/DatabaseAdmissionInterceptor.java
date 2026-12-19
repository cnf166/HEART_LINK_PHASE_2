package com.example.heartlink.common.admission;

import com.example.heartlink.common.error.ApiError;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.method.HandlerMethod;
import org.springframework.web.servlet.AsyncHandlerInterceptor;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Objects;

/** HTTP adapter that acquires admission before controller execution. */
public final class DatabaseAdmissionInterceptor implements AsyncHandlerInterceptor {

    private static final String LEASE_ATTRIBUTE = DatabaseAdmissionInterceptor.class.getName() + ".lease";
    private static final JsonMapper JSON = JsonMapper.builder().build();

    private final DatabaseAdmission admission;

    public DatabaseAdmissionInterceptor(DatabaseAdmission admission) {
        this.admission = Objects.requireNonNull(admission, "admission must not be null");
    }

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler)
            throws IOException {
        if (!(handler instanceof HandlerMethod)) {
            return true;
        }
        if (request.getAttribute(LEASE_ATTRIBUTE) instanceof DatabaseAdmission.Lease) {
            return true;
        }

        DatabaseAdmission.RequestClass requestClass = requestClass(request);
        var lease = admission.tryAcquire(requestClass);
        if (lease.isEmpty()) {
            writeBusy(response);
            return false;
        }
        request.setAttribute(LEASE_ATTRIBUTE, lease.orElseThrow());
        return true;
    }

    @Override
    public void afterCompletion(HttpServletRequest request, HttpServletResponse response, Object handler,
                                Exception exception) {
        release(request, true);
    }

    @Override
    public void afterConcurrentHandlingStarted(HttpServletRequest request, HttpServletResponse response,
                                               Object handler) {
        release(request, false);
    }

    private static void release(HttpServletRequest request, boolean removeAttribute) {
        Object value = request.getAttribute(LEASE_ATTRIBUTE);
        if (value instanceof DatabaseAdmission.Lease lease) {
            lease.close();
            if (removeAttribute) {
                request.removeAttribute(LEASE_ATTRIBUTE);
            }
        }
    }

    private static DatabaseAdmission.RequestClass requestClass(HttpServletRequest request) {
        String path = request.getRequestURI().substring(request.getContextPath().length());
        if ("POST".equalsIgnoreCase(request.getMethod()) && "/api/v1/swipes".equals(path)) {
            return DatabaseAdmission.RequestClass.SWIPE;
        }
        return DatabaseAdmission.RequestClass.OTHER_DATABASE_HTTP;
    }

    private static void writeBusy(HttpServletResponse response) throws IOException {
        response.setStatus(HttpStatus.SERVICE_UNAVAILABLE.value());
        response.setHeader(HttpHeaders.RETRY_AFTER, "1");
        response.setContentType(MediaType.APPLICATION_JSON_VALUE);
        response.setCharacterEncoding(StandardCharsets.UTF_8.name());
        response.getWriter().write(JSON.writeValueAsString(
                ApiError.of("SERVICE_BUSY", "Service is busy. Retry after 1 second.")));
    }
}
