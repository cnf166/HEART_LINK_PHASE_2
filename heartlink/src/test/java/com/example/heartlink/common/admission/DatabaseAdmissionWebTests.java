package com.example.heartlink.common.admission;

import com.example.heartlink.common.security.JwtAuthFilter;
import com.example.heartlink.common.security.JwtService;
import com.example.heartlink.common.security.SecurityConfig;
import com.example.heartlink.common.ratelimit.RateLimitConfig;
import com.example.heartlink.swipe.SwipeController;
import com.example.heartlink.swipe.SwipeService;
import com.example.heartlink.swipe.dto.SwipeResponse;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(
        controllers = SwipeController.class,
        properties = {
                "app.db-admission.enabled=true",
                "app.db-admission.reserved-non-swipe-slots=2"
        }
)
@Import({DatabaseAdmissionConfig.class, RateLimitConfig.class, SecurityConfig.class,
        JwtService.class, JwtAuthFilter.class, DatabaseAdmissionWebTests.HikariTestConfiguration.class})
class DatabaseAdmissionWebTests {

    @Autowired MockMvc mvc;
    @Autowired DatabaseAdmission admission;
    @Autowired JwtService jwtService;
    @MockitoBean SwipeService swipeService;

    @Test
    void rejectsBeforeControllerAndDoesNotConsumePerUserRateLimitQuota() throws Exception {
        var occupied = java.util.stream.IntStream.range(0, 4)
                .mapToObj(ignored -> admission.tryAcquire(DatabaseAdmission.RequestClass.OTHER_DATABASE_HTTP)
                        .orElseThrow())
                .toList();
        String auth = "Bearer " + jwtService.issue(42L);

        mvc.perform(swipe(auth))
                .andExpect(status().isServiceUnavailable())
                .andExpect(header().string("Retry-After", "1"))
                .andExpect(jsonPath("$.error.code").value("SERVICE_BUSY"));
        verifyNoInteractions(swipeService);
        occupied.forEach(DatabaseAdmission.Lease::close);

        when(swipeService.swipe(anyLong(), any())).thenReturn(new SwipeResponse(1L, false, null));
        for (int index = 0; index < 12; index++) {
            mvc.perform(swipe(auth)).andExpect(status().isCreated());
        }
        mvc.perform(swipe(auth)).andExpect(status().isTooManyRequests());
        verify(swipeService, times(12)).swipe(anyLong(), any());
    }

    private static org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder swipe(String auth) {
        return post("/api/v1/swipes")
                .header("Authorization", auth)
                .contentType(MediaType.APPLICATION_JSON)
                .content("{\"target_id\":2,\"action\":\"like\"}");
    }

    @TestConfiguration
    static class HikariTestConfiguration {
        @Bean
        HikariDataSource dataSource() {
            HikariDataSource dataSource = new HikariDataSource();
            dataSource.setMaximumPoolSize(4);
            return dataSource;
        }
    }

}
