package com.example.heartlink;

import java.util.concurrent.ThreadLocalRandom;

import com.example.heartlink.common.security.JwtAuthFilter;
import com.example.heartlink.common.security.JwtService;
import com.example.heartlink.entity.User;
import com.example.heartlink.repository.UserRepository;
import com.example.heartlink.swipe.SwipeService;
import com.example.heartlink.swipe.dto.SwipeRequest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * End-to-end PostgreSQL integration tests for the Phase 2 rate limiter (Issue #17).
 * Opt-in via HEARTLINK_DB_TESTS=true, using the same disposable PostgreSQL test instance as Phase1ApiTests.
 */
@EnabledIfEnvironmentVariable(named = "HEARTLINK_DB_TESTS", matches = "true")
@SpringBootTest(properties = {
        "spring.datasource.url=jdbc:postgresql://localhost:55432/heartlink_test",
        "spring.datasource.username=postgres", "spring.datasource.password=test",
        "spring.jpa.hibernate.ddl-auto=create-drop",
        "app.jwt.secret=phase2-rate-limit-test-secret-32-bytes",
        "app.rate-limit.enabled=true",
        "spring.main.allow-bean-definition-overriding=true"
})
class RateLimitApiTests {

    private static final long SEC = 1_000_000_000L;

    @TestConfiguration
    static class TestClockConfig {
        @Bean
        AtomicLong testNanoClock() {
            return new AtomicLong(100 * SEC);
        }

        @Bean("rateLimitNanoTimeSource")
        LongSupplier rateLimitNanoTimeSource(AtomicLong testNanoClock) {
            return testNanoClock::get;
        }
    }

    @Autowired WebApplicationContext context;
    @Autowired JwtAuthFilter jwtAuthFilter;
    @Autowired JwtService jwt;
    @Autowired UserRepository users;
    @Autowired SwipeService swipes;
    @Autowired JdbcTemplate jdbc;
    @Autowired AtomicLong testNanoClock;

    MockMvc mvc;

    @BeforeEach
    void setUp() {
        // Advance clock past sustained window so every test starts with clean windows
        testNanoClock.addAndGet(120 * SEC);
        mvc = MockMvcBuilders.webAppContextSetup(context).addFilters(jwtAuthFilter).build();
        jdbc.update("delete from refresh_tokens");
        jdbc.update("delete from notifications");
        jdbc.update("delete from messages");
        jdbc.update("delete from matches");
        jdbc.update("delete from pair_likes");
        jdbc.update("delete from swipes");
        jdbc.update("delete from users");
    }

    private Long createUser(String tag) {
        return users.saveAndFlush(User.builder()
                .email(tag + "@example.com")
                .name(tag)
                .bio("bio")
                .passwordHash("unused")
                .build()).getId();
    }

    private String auth(Long userId) {
        return "Bearer " + jwt.issue(userId);
    }

    @Test
    void enforcesSwipeAndMessageLimitsWithZeroDbCounterWritesOnRejection() throws Exception {
        Long memberA = createUser("member-a");
        Long memberB = createUser("member-b");
        List<Long> targets = new ArrayList<>();
        for (int i = 0; i < 15; i++) {
            targets.add(createUser("target-" + i));
        }

        // RL-3a: 12 swipes succeed, excess rejected with 429 + Retry-After + ApiError
        for (int i = 0; i < 12; i++) {
            mvc.perform(post("/api/v1/swipes")
                            .with(req -> { req.setRemoteAddr("127.0.0.1"); return req; })
                            .header("Authorization", auth(memberA))
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"target_id\":" + targets.get(i) + ",\"action\":\"like\"}"))
                    .andExpect(status().isCreated());
        }

        // Snapshot DB row counts & PostgreSQL write stats before rejected 429 burst (NFR-R3)
        Long swipesBefore = jdbc.queryForObject("select count(*) from swipes", Long.class);
        Long dbWritesBefore = currentDbTupleWrites();

        MvcResult rejected = null;
        for (int i = 12; i < 15; i++) {
            rejected = mvc.perform(post("/api/v1/swipes")
                            .with(req -> { req.setRemoteAddr("127.0.0.1"); return req; })
                            .header("Authorization", auth(memberA))
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"target_id\":" + targets.get(i) + ",\"action\":\"like\"}"))
                    .andExpect(status().isTooManyRequests())
                    .andExpect(header().exists("Retry-After"))
                    .andExpect(jsonPath("$.error.code").value("RATE_LIMIT_EXCEEDED"))
                    .andReturn();
        }

        // NFR-R3: zero DB counter writes and zero swipe rows added on rejected requests
        assertThat(jdbc.queryForObject("select count(*) from swipes", Long.class)).isEqualTo(swipesBefore);
        assertThat(currentDbTupleWrites()).isEqualTo(dbWritesBefore);
        Integer rateLimitTables = jdbc.queryForObject(
                "select count(*) from information_schema.tables where table_schema = 'public' and table_name like '%rate%'",
                Integer.class);
        assertThat(rateLimitTables).isZero();

        // RL-4: Member B behind exact same IP 127.0.0.1 is unaffected
        mvc.perform(post("/api/v1/swipes")
                        .with(req -> { req.setRemoteAddr("127.0.0.1"); return req; })
                        .header("Authorization", auth(memberB))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"target_id\":" + targets.get(0) + ",\"action\":\"like\"}"))
                .andExpect(status().isCreated());

        // RL-5: Wait Retry-After seconds -> Member A recovers and succeeds
        long retryAfter = Long.parseLong(rejected.getResponse().getHeader("Retry-After"));
        assertThat(retryAfter).isGreaterThanOrEqualTo(1L);
        testNanoClock.addAndGet(retryAfter * SEC);
        mvc.perform(post("/api/v1/swipes")
                        .header("Authorization", auth(memberA))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"target_id\":" + targets.get(12) + ",\"action\":\"like\"}"))
                .andExpect(status().isCreated());
    }

    @Test
    void enforcesGlobalChatSendQuotaAcrossMatchesWhileExcludingGetHistory() throws Exception {
        Long a = createUser("chat-a");
        Long b = createUser("chat-b");
        Long c = createUser("chat-c");

        swipes.swipe(a, new SwipeRequest(b, "like"));
        Long matchAB = swipes.swipe(b, new SwipeRequest(a, "like")).match().id();
        swipes.swipe(a, new SwipeRequest(c, "like"));
        Long matchAC = swipes.swipe(c, new SwipeRequest(a, "like")).match().id();

        // 3 messages in matchAB + 3 messages in matchAC = 6 burst limit
        for (int i = 0; i < 3; i++) {
            mvc.perform(post("/api/v1/matches/" + matchAB + "/messages")
                            .header("Authorization", auth(a))
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"content\":\"msg-ab-" + i + "\",\"idempotency_key\":" + ThreadLocalRandom.current().nextInt() + "}"))
                    .andExpect(status().isCreated());
            mvc.perform(post("/api/v1/matches/" + matchAC + "/messages")
                            .header("Authorization", auth(a))
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"content\":\"msg-ac-" + i + "\",\"idempotency_key\":" + ThreadLocalRandom.current().nextInt() + "}"))
                    .andExpect(status().isCreated());
        }

        // 7th send fails with 429 and does not insert a message
        mvc.perform(post("/api/v1/matches/" + matchAB + "/messages")
                        .header("Authorization", auth(a))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"content\":\"blocked\",\"idempotency_key\":" + ThreadLocalRandom.current().nextInt() + "}"))
                .andExpect(status().isTooManyRequests())
                .andExpect(jsonPath("$.error.code").value("RATE_LIMIT_EXCEEDED"));
        assertThat(jdbc.queryForObject("select count(*) from messages", Long.class)).isEqualTo(6L);

        // GET chat history remains unthrottled
        for (int i = 0; i < 10; i++) {
            mvc.perform(get("/api/v1/matches/" + matchAB + "/messages").header("Authorization", auth(a)))
                    .andExpect(status().isOk());
        }
    }

    private Long currentDbTupleWrites() {
        jdbc.execute("select pg_stat_force_next_flush()");
        jdbc.execute("select pg_stat_clear_snapshot()");
        return jdbc.queryForObject(
                "select coalesce(sum(n_tup_ins + n_tup_upd + n_tup_del), 0) from pg_stat_user_tables",
                Long.class);
    }
}
