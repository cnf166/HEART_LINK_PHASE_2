package com.example.heartlink.common.ratelimit;

import java.util.concurrent.ThreadLocalRandom;

import com.example.heartlink.auth.AuthController;
import com.example.heartlink.auth.AuthService;
import com.example.heartlink.auth.dto.TokenResponse;
import com.example.heartlink.chat.ChatController;
import com.example.heartlink.chat.ChatService;
import com.example.heartlink.chat.dto.MessagePageResponse;
import com.example.heartlink.chat.dto.MessageResponse;
import com.example.heartlink.common.error.GlobalExceptionHandler;
import com.example.heartlink.common.security.JwtAuthFilter;
import com.example.heartlink.common.security.JwtProperties;
import com.example.heartlink.common.security.JwtService;
import com.example.heartlink.match.MatchController;
import com.example.heartlink.match.MatchService;
import com.example.heartlink.match.dto.MatchPageResponse;
import com.example.heartlink.recommendation.RecommendationController;
import com.example.heartlink.recommendation.RecommendationService;
import com.example.heartlink.recommendation.dto.RecommendationResponse;
import com.example.heartlink.swipe.SwipeController;
import com.example.heartlink.swipe.SwipeService;
import com.example.heartlink.swipe.dto.SwipeResponse;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class RateLimitInterceptorTests {

    private static final long SEC = 1_000_000_000L;

    private AtomicLong clock;
    private JwtService jwtService;
    private SwipeService swipeService;
    private ChatService chatService;
    private AuthService authService;
    private RecommendationService recommendationService;
    private MatchService matchService;
    private MockMvc mvc;

    @BeforeEach
    void setUp() {
        clock = new AtomicLong(10 * SEC);
        jwtService = new JwtService(
                new JwtProperties("test-secret-test-secret-test-secret-123", 3600, 604800),
                Clock.systemUTC());
        swipeService = mock(SwipeService.class);
        chatService = mock(ChatService.class);
        authService = mock(AuthService.class);
        recommendationService = mock(RecommendationService.class);
        matchService = mock(MatchService.class);

        when(swipeService.swipe(anyLong(), any()))
                .thenReturn(new SwipeResponse(1L, false, null));
        when(chatService.send(anyLong(), anyLong(), any()))
                .thenReturn(new MessageResponse(1L, 1L, "hi", Instant.EPOCH));
        when(chatService.list(anyLong(), anyLong(), anyInt(), any()))
                .thenReturn(new MessagePageResponse(List.of(), null));
        when(authService.login(any()))
                .thenReturn(TokenResponse.bearer("access", 3600, "refresh"));
        when(recommendationService.list(anyLong(), anyInt(), anyLong()))
                .thenReturn(new RecommendationResponse(List.of(), 0));
        when(matchService.listActive(anyLong(), anyInt(), anyLong()))
                .thenReturn(new MatchPageResponse(List.of(), 20, 0L, 0L));

        var props = new RateLimitProperties(
                true,
                50_000,
                Duration.ofSeconds(60),
                new RateLimitProperties.ActionLimit(36, Duration.ofSeconds(60), 12, Duration.ofSeconds(10)),
                new RateLimitProperties.ActionLimit(12, Duration.ofSeconds(60), 6, Duration.ofSeconds(10))
        );
        var limiter = new SlidingWindowRateLimiter(props, clock::get);
        var interceptor = new RateLimitInterceptor(limiter);

        mvc = MockMvcBuilders.standaloneSetup(
                        new SwipeController(swipeService),
                        new ChatController(chatService),
                        new AuthController(authService),
                        new RecommendationController(recommendationService),
                        new MatchController(matchService))
                .setControllerAdvice(new GlobalExceptionHandler())
                .addFilters(new JwtAuthFilter(jwtService))
                .addInterceptors(interceptor)
                .build();
    }

    private String bearer(long userId) {
        return "Bearer " + jwtService.issue(userId);
    }

    @Test
    void rejectsSwipeOverLimitWith429AndRetryAfterWithoutInvokingService() throws Exception {
        for (int i = 0; i < 12; i++) {
            mvc.perform(post("/api/v1/swipes")
                            .header("Authorization", bearer(1L))
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"target_id\":2,\"action\":\"like\"}"))
                    .andExpect(status().isCreated());
        }

        // 13th and 14th must return 429 + Retry-After + ApiError JSON and never touch SwipeService
        for (int i = 0; i < 2; i++) {
            mvc.perform(post("/api/v1/swipes")
                            .header("Authorization", bearer(1L))
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"target_id\":2,\"action\":\"like\"}"))
                    .andExpect(status().isTooManyRequests())
                    .andExpect(header().string("Retry-After", "10"))
                    .andExpect(jsonPath("$.error.code").value("RATE_LIMIT_EXCEEDED"))
                    .andExpect(jsonPath("$.error.message").isString());
        }

        verify(swipeService, times(12)).swipe(anyLong(), any());
    }

    @Test
    void enforcesGlobalMessageLimitConcurrentlyAcrossDifferentMatchesAndSkipsServiceOn429() throws Exception {
        int threads = 12;
        var barrier = new CyclicBarrier(threads);
        try (var pool = Executors.newFixedThreadPool(threads)) {
            List<Future<Integer>> futures = new ArrayList<>(threads);
            for (int i = 0; i < threads; i++) {
                final long matchId = 10L + (i % 4); // spread across 4 distinct matches for the same user
                futures.add(pool.submit(() -> {
                    barrier.await(5, TimeUnit.SECONDS);
                    return mvc.perform(post("/api/v1/matches/" + matchId + "/messages")
                                    .header("Authorization", bearer(1L))
                                    .contentType(MediaType.APPLICATION_JSON)
                                    .content("{\"content\":\"hello\",\"idempotency_key\":" + ThreadLocalRandom.current().nextInt() + "}"))
                            .andReturn().getResponse().getStatus();
                }));
            }
            int created = 0;
            int rejected = 0;
            for (Future<Integer> f : futures) {
                int st = f.get(10, TimeUnit.SECONDS);
                if (st == 201) created++;
                else if (st == 429) rejected++;
            }
            assertThat(created).isEqualTo(6);
            assertThat(rejected).isEqualTo(6);
        }

        verify(chatService, times(6)).send(anyLong(), anyLong(), any());
    }

    @Test
    void countsAuthenticatedRequestsBeforeValidationSoInvalidSpamIsThrottled() throws Exception {
        for (int i = 0; i < 6; i++) {
            mvc.perform(post("/api/v1/matches/10/messages")
                            .header("Authorization", bearer(5L))
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{"))
                    .andExpect(status().isBadRequest());
        }
        mvc.perform(post("/api/v1/matches/10/messages")
                        .header("Authorization", bearer(5L))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"content\":\"after spam\",\"idempotency_key\":" + ThreadLocalRandom.current().nextInt() + "}"))
                .andExpect(status().isTooManyRequests())
                .andExpect(jsonPath("$.error.code").value("RATE_LIMIT_EXCEEDED"));

        verify(chatService, times(0)).send(anyLong(), anyLong(), any());
    }

    @Test
    void excludesGetHistoryRecommendationsMatchesAndPublicAuthEndpoints() throws Exception {
        // Exhaust both swipe and message quotas for user 1
        for (int i = 0; i < 12; i++) {
            mvc.perform(post("/api/v1/swipes")
                            .header("Authorization", bearer(1L))
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"target_id\":2,\"action\":\"like\"}"))
                    .andExpect(status().isCreated());
        }
        for (int i = 0; i < 6; i++) {
            mvc.perform(post("/api/v1/matches/10/messages")
                            .header("Authorization", bearer(1L))
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"content\":\"hi\",\"idempotency_key\":" + ThreadLocalRandom.current().nextInt() + "}"))
                    .andExpect(status().isCreated());
        }

        for (int i = 0; i < 15; i++) {
            mvc.perform(get("/api/v1/matches/10/messages").header("Authorization", bearer(1L)))
                    .andExpect(status().isOk());
            mvc.perform(get("/api/v1/recommendations?limit=20").header("Authorization", bearer(1L)))
                    .andExpect(status().isOk());
            mvc.perform(get("/api/v1/matches?limit=20&offset=0").header("Authorization", bearer(1L)))
                    .andExpect(status().isOk());
            mvc.perform(post("/api/v1/auth/login")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"email\":\"a@example.com\",\"password\":\"secret123\"}"))
                    .andExpect(status().isOk());
        }
    }

    @Test
    void isolatesSwipeAndMessageAccountsBehindSameIpConcurrently_RL4() throws Exception {
        var barrier = new CyclicBarrier(2);
        try (var pool = Executors.newFixedThreadPool(2)) {
            Future<Integer> abuserSwipes = pool.submit(() -> {
                barrier.await(5, TimeUnit.SECONDS);
                int rej = 0;
                for (int i = 0; i < 24; i++) {
                    int st = mvc.perform(post("/api/v1/swipes")
                                    .with(req -> { req.setRemoteAddr("127.0.0.1"); return req; })
                                    .header("Authorization", bearer(1L))
                                    .contentType(MediaType.APPLICATION_JSON)
                                    .content("{\"target_id\":9,\"action\":\"like\"}"))
                            .andReturn().getResponse().getStatus();
                    if (st == 429) rej++;
                }
                return rej;
            });
            Future<Integer> normalSwipes = pool.submit(() -> {
                barrier.await(5, TimeUnit.SECONDS);
                int rej = 0;
                for (int i = 0; i < 12; i++) {
                    int st = mvc.perform(post("/api/v1/swipes")
                                    .with(req -> { req.setRemoteAddr("127.0.0.1"); return req; })
                                    .header("Authorization", bearer(2L))
                                    .contentType(MediaType.APPLICATION_JSON)
                                    .content("{\"target_id\":9,\"action\":\"like\"}"))
                            .andReturn().getResponse().getStatus();
                    if (st == 429) rej++;
                }
                return rej;
            });
            assertThat(abuserSwipes.get(10, TimeUnit.SECONDS)).isEqualTo(12);
            assertThat(normalSwipes.get(10, TimeUnit.SECONDS)).isZero();

            // Repeat shared-IP isolation for chat messages
            Future<Integer> abuserMsgs = pool.submit(() -> {
                barrier.await(5, TimeUnit.SECONDS);
                int rej = 0;
                for (int i = 0; i < 12; i++) {
                    int st = mvc.perform(post("/api/v1/matches/10/messages")
                                    .with(req -> { req.setRemoteAddr("127.0.0.1"); return req; })
                                    .header("Authorization", bearer(1L))
                                    .contentType(MediaType.APPLICATION_JSON)
                                    .content("{\"content\":\"spam\",\"idempotency_key\":" + ThreadLocalRandom.current().nextInt() + "}"))
                            .andReturn().getResponse().getStatus();
                    if (st == 429) rej++;
                }
                return rej;
            });
            Future<Integer> normalMsgs = pool.submit(() -> {
                barrier.await(5, TimeUnit.SECONDS);
                int rej = 0;
                for (int i = 0; i < 6; i++) {
                    int st = mvc.perform(post("/api/v1/matches/10/messages")
                                    .with(req -> { req.setRemoteAddr("127.0.0.1"); return req; })
                                    .header("Authorization", bearer(2L))
                                    .contentType(MediaType.APPLICATION_JSON)
                                    .content("{\"content\":\"ok\",\"idempotency_key\":" + ThreadLocalRandom.current().nextInt() + "}"))
                            .andReturn().getResponse().getStatus();
                    if (st == 429) rej++;
                }
                return rej;
            });
            assertThat(abuserMsgs.get(10, TimeUnit.SECONDS)).isEqualTo(6);
            assertThat(normalMsgs.get(10, TimeUnit.SECONDS)).isZero();
        }
    }

    @Test
    void recoversAfterWaitingAdvertisedRetryAfterHeader_RL5() throws Exception {
        for (int i = 0; i < 6; i++) {
            mvc.perform(post("/api/v1/matches/10/messages")
                            .header("Authorization", bearer(7L))
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"content\":\"hi\",\"idempotency_key\":" + ThreadLocalRandom.current().nextInt() + "}"))
                    .andExpect(status().isCreated());
        }

        clock.addAndGet(3_500_000_000L); // 3.5s elapsed -> 6.5s remaining -> Retry-After: 7
        MvcResult rejected = mvc.perform(post("/api/v1/matches/10/messages")
                        .header("Authorization", bearer(7L))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"content\":\"too soon\",\"idempotency_key\":" + ThreadLocalRandom.current().nextInt() + "}"))
                .andExpect(status().isTooManyRequests())
                .andReturn();

        long retryAfter = Long.parseLong(rejected.getResponse().getHeader("Retry-After"));
        assertThat(retryAfter).isEqualTo(7L);

        clock.addAndGet(retryAfter * SEC);
        mvc.perform(post("/api/v1/matches/10/messages")
                        .header("Authorization", bearer(7L))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"content\":\"recovered\",\"idempotency_key\":" + ThreadLocalRandom.current().nextInt() + "}"))
                .andExpect(status().isCreated());
    }
}
