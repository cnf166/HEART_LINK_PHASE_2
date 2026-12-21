package com.example.heartlink.common.ratelimit;

import java.util.concurrent.ThreadLocalRandom;

import com.example.heartlink.chat.ChatController;
import com.example.heartlink.common.admission.DatabaseAdmission;
import com.example.heartlink.common.admission.DatabaseAdmissionConfig;
import com.example.heartlink.common.admission.DatabaseAdmissionInterceptor;
import com.example.heartlink.chat.ChatService;
import com.example.heartlink.chat.dto.MessageResponse;
import com.example.heartlink.common.security.JwtAuthFilter;
import com.example.heartlink.common.security.JwtService;
import com.example.heartlink.common.security.SecurityConfig;
import com.example.heartlink.swipe.SwipeController;
import com.example.heartlink.swipe.SwipeService;
import com.example.heartlink.swipe.dto.SwipeResponse;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Verifies Spring WebMVC wiring when {@code app.rate-limit.enabled=false}:
 * neither {@link SlidingWindowRateLimiter} nor {@link RateLimitInterceptor} is created or registered,
 * and >24 swipes and >12 messages succeed within 1 second with 0 HTTP 429 responses.
 */
@WebMvcTest(
        controllers = {SwipeController.class, ChatController.class},
        properties = "app.rate-limit.enabled=false"
)
@Import({RateLimitConfig.class, DatabaseAdmissionConfig.class, SecurityConfig.class, JwtService.class, JwtAuthFilter.class})
class RateLimitDisabledWebTests {

    @Autowired MockMvc mvc;
    @Autowired ApplicationContext context;
    @Autowired JwtService jwtService;

    @MockitoBean SwipeService swipeService;
    @MockitoBean ChatService chatService;

    @Test
    void disabledLimiterCreatesNoBeansAndAllowsHighBurstWithout429() throws Exception {
        assertThat(context.getBeansOfType(SlidingWindowRateLimiter.class)).isEmpty();
        assertThat(context.getBeansOfType(RateLimitInterceptor.class)).isEmpty();
        assertThat(context.getBeansOfType(DatabaseAdmission.class)).isEmpty();
        assertThat(context.getBeansOfType(DatabaseAdmissionInterceptor.class)).isEmpty();

        when(swipeService.swipe(anyLong(), any()))
                .thenReturn(new SwipeResponse(1L, false, null));
        when(chatService.send(anyLong(), anyLong(), any()))
                .thenReturn(new MessageResponse(1L, 1L, "ok", Instant.EPOCH));

        String auth = "Bearer " + jwtService.issue(42L);
        for (int i = 0; i < 30; i++) {
            mvc.perform(post("/api/v1/swipes")
                            .header("Authorization", auth)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"target_id\":2,\"action\":\"like\"}"))
                    .andExpect(status().isCreated());
        }
        for (int i = 0; i < 15; i++) {
            mvc.perform(post("/api/v1/matches/10/messages")
                            .header("Authorization", auth)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"content\":\"hi\",\"idempotency_key\":" + ThreadLocalRandom.current().nextInt() + "}"))
                    .andExpect(status().isCreated());
        }
    }
}
