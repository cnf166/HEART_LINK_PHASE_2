package com.example.heartlink.common.admission;

import jakarta.servlet.http.HttpServletResponse;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.web.method.HandlerMethod;

import java.lang.reflect.Method;

import static org.assertj.core.api.Assertions.assertThat;

class DatabaseAdmissionInterceptorTests {

    private final Endpoint endpoint = new Endpoint();
    private final DatabaseAdmission admission = new DatabaseAdmission(1, 1);
    private final DatabaseAdmissionInterceptor interceptor = new DatabaseAdmissionInterceptor(admission);

    @Test
    void rejectsSaturatedRequestBeforeControllerWithServiceBusyResponse() throws Exception {
        var current = admission.tryAcquire(DatabaseAdmission.RequestClass.OTHER_DATABASE_HTTP)
                .orElseThrow();
        MockHttpServletRequest request = request("/api/v1/auth/login", "POST");
        MockHttpServletResponse response = new MockHttpServletResponse();

        boolean proceed = interceptor.preHandle(request, response, handler("login"));

        assertThat(proceed).isFalse();
        assertThat(response.getStatus()).isEqualTo(HttpServletResponse.SC_SERVICE_UNAVAILABLE);
        assertThat(response.getHeader(HttpHeaders.RETRY_AFTER)).isEqualTo("1");
        assertThat(response.getContentAsString()).contains("SERVICE_BUSY");
        current.close();
    }

    @Test
    void releasesPermitAtAsyncHandoffAndDoesNotReacquireOnRedispatch() throws Exception {
        MockHttpServletRequest request = request("/api/v1/notifications/stream", "GET");
        MockHttpServletResponse response = new MockHttpServletResponse();
        Object handler = handler("login");

        assertThat(interceptor.preHandle(request, response, handler)).isTrue();
        interceptor.afterConcurrentHandlingStarted(request, response, handler);
        interceptor.afterConcurrentHandlingStarted(request, response, handler);
        assertThat(interceptor.preHandle(request, response, handler)).isTrue();

        var other = admission.tryAcquire(DatabaseAdmission.RequestClass.OTHER_DATABASE_HTTP);
        assertThat(other).isPresent();
        other.orElseThrow().close();
        interceptor.afterCompletion(request, response, handler, null);
    }

    @Test
    void releasesPermitAfterHandlerException() throws Exception {
        MockHttpServletRequest request = request("/api/v1/auth/login", "POST");
        MockHttpServletResponse response = new MockHttpServletResponse();
        Object handler = handler("login");

        assertThat(interceptor.preHandle(request, response, handler)).isTrue();
        interceptor.afterCompletion(request, response, handler, new IllegalStateException("handler failed"));

        var next = admission.tryAcquire(DatabaseAdmission.RequestClass.OTHER_DATABASE_HTTP).orElseThrow();
        next.close();
    }

    private static MockHttpServletRequest request(String uri, String method) {
        MockHttpServletRequest request = new MockHttpServletRequest(method, uri);
        request.setRequestURI(uri);
        return request;
    }

    private Object handler(String methodName) throws Exception {
        Method method = Endpoint.class.getMethod(methodName);
        return new HandlerMethod(endpoint, method);
    }

    public static class Endpoint {
        public void login() { }
        public void swipe() { }
    }
}
