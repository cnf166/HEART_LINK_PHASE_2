package com.example.heartlink.chat.experimental;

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
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.nullValue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@EnabledIfEnvironmentVariable(named = "HEARTLINK_DB_TESTS", matches = "true")
@SpringBootTest(properties = {
        "spring.datasource.url=jdbc:postgresql://localhost:55432/heartlink_test",
        "spring.datasource.username=postgres",
        "spring.datasource.password=test",
        "spring.jpa.hibernate.ddl-auto=create-drop",
        "app.jwt.secret=issue11-cursor-test-secret-32-bytes!",
        "app.rate-limit.enabled=false",
        "app.chat-experiment.mode=cursor"
})
class ChatCursorApiTests {

    private static final JsonMapper JSON = JsonMapper.builder().build();

    @Autowired WebApplicationContext context;
    @Autowired JwtAuthFilter filter;
    @Autowired JwtService jwt;
    @Autowired UserRepository users;
    @Autowired SwipeService swipes;
    @Autowired JdbcTemplate jdbc;

    MockMvc mvc;
    Long userA;
    Long userB;
    Long outsider;
    Long matchId;

    @BeforeEach
    void setUp() {
        mvc = MockMvcBuilders.webAppContextSetup(context).addFilters(filter).build();
        jdbc.update("delete from refresh_tokens");
        jdbc.update("delete from notifications");
        jdbc.update("delete from messages");
        jdbc.update("delete from matches");
        jdbc.update("delete from pair_likes");
        jdbc.update("delete from swipes");
        jdbc.update("delete from users");
        userA = createUser("cursor-a");
        userB = createUser("cursor-b");
        outsider = createUser("cursor-c");
        swipes.swipe(userA, new SwipeRequest(userB, "like"));
        matchId = swipes.swipe(userB, new SwipeRequest(userA, "like")).match().id();
    }

    @Test
    void cursorModeLeavesChatSseDisabled() throws Exception {
        assertThat(context.containsBeanDefinition("chatHintStream")).isFalse();
        mvc.perform(get("/api/v1/experimental/chat/stream")
                        .header("Authorization", auth(userA)))
                .andExpect(status().isNotFound());
    }

    @Test
    void afterCursorHandlesEmptyMatchAscendingOrderAndCompleteMultiPageCatchUp() throws Exception {
        String expPath = "/api/v1/experimental/matches/" + matchId + "/messages";
        String sendPath = "/api/v1/matches/" + matchId + "/messages";

        // Empty match (H = 0) supports after=0 uniformly
        mvc.perform(get(expPath + "?after=0&limit=5").header("Authorization", auth(userB)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.items").isEmpty())
                .andExpect(jsonPath("$.next_before").value(nullValue()))
                .andExpect(jsonPath("$.next_after").value(nullValue()));

        // Send 7 messages (more than page limit=3)
        List<Long> committedIds = new ArrayList<>();
        for (int i = 1; i <= 7; i++) {
            String body = mvc.perform(post(sendPath)
                            .header("Authorization", auth(i % 2 == 1 ? userA : userB))
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"content\":\"msg-" + i + "\",\"idempotency_key\":" + ThreadLocalRandom.current().nextInt() + "}"))
                    .andExpect(status().isCreated())
                    .andReturn().getResponse().getContentAsString();
            committedIds.add(JSON.readTree(body).get("id").asLong());
        }

        // First poll with after=0 and limit=3 returns oldest 3 ascending and next_after = 3rd id
        String page1 = mvc.perform(get(expPath + "?after=0&limit=3").header("Authorization", auth(userB)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.items.length()").value(3))
                .andExpect(jsonPath("$.items[0].id").value(committedIds.get(0)))
                .andExpect(jsonPath("$.items[1].id").value(committedIds.get(1)))
                .andExpect(jsonPath("$.items[2].id").value(committedIds.get(2)))
                .andExpect(jsonPath("$.next_before").value(nullValue()))
                .andExpect(jsonPath("$.next_after").value(committedIds.get(2)))
                .andReturn().getResponse().getContentAsString();

        // Drain all remaining pages via next_after with zero gaps and zero duplicates
        List<Long> observedOrder = new ArrayList<>();
        LinkedHashSet<Long> uniqueIds = new LinkedHashSet<>();
        JsonNode current = JSON.readTree(page1);
        while (true) {
            for (JsonNode item : current.get("items")) {
                long id = item.get("id").asLong();
                observedOrder.add(id);
                uniqueIds.add(id);
            }
            JsonNode nextAfter = current.get("next_after");
            if (nextAfter == null || nextAfter.isNull()) {
                break;
            }
            String nextBody = mvc.perform(get(expPath + "?after=" + nextAfter.asLong() + "&limit=3")
                            .header("Authorization", auth(userB)))
                    .andExpect(status().isOk())
                    .andReturn().getResponse().getContentAsString();
            current = JSON.readTree(nextBody);
        }

        assertThat(observedOrder).containsExactlyElementsOf(committedIds);
        assertThat(uniqueIds).containsExactlyElementsOf(committedIds);

        // Idle poll at latest ID returns empty with null next_after
        long latestId = committedIds.getLast();
        mvc.perform(get(expPath + "?after=" + latestId + "&limit=20").header("Authorization", auth(userB)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.items").isEmpty())
                .andExpect(jsonPath("$.next_after").value(nullValue()));
    }

    @Test
    void preservesBeforePaginationUnchangedAndRejectsCombinedOrInvalidCursors() throws Exception {
        String prodPath = "/api/v1/matches/" + matchId + "/messages";
        String expPath = "/api/v1/experimental/matches/" + matchId + "/messages";

        List<Long> ids = new ArrayList<>();
        for (int i = 1; i <= 3; i++) {
            String body = mvc.perform(post(prodPath)
                            .header("Authorization", auth(userA))
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"content\":\"hist-" + i + "\",\"idempotency_key\":" + ThreadLocalRandom.current().nextInt() + "}"))
                    .andExpect(status().isCreated())
                    .andReturn().getResponse().getContentAsString();
            ids.add(JSON.readTree(body).get("id").asLong());
        }

        // Production endpoint keeps Phase 1 schema unchanged
        mvc.perform(get(prodPath + "?limit=2").header("Authorization", auth(userA)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.items[0].id").value(ids.get(2)))
                .andExpect(jsonPath("$.items[1].id").value(ids.get(1)))
                .andExpect(jsonPath("$.next_before").value(ids.get(1)))
                .andExpect(jsonPath("$.next_after").doesNotExist());

        // Experimental endpoint preserves backward `before` semantics (DESC + next_before)
        mvc.perform(get(expPath + "?limit=1&before=" + ids.get(2)).header("Authorization", auth(userA)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.items[0].id").value(ids.get(1)))
                .andExpect(jsonPath("$.next_before").value(ids.get(1)))
                .andExpect(jsonPath("$.next_after").value(nullValue()));

        // Simultaneous before & after is rejected with 400 VALIDATION_ERROR
        mvc.perform(get(expPath + "?before=" + ids.get(2) + "&after=" + ids.get(0))
                        .header("Authorization", auth(userA)))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error.code").value("VALIDATION_ERROR"));

        for (String badQuery : List.of("after=-1", "before=0", "before=-5", "limit=0", "limit=51", "after=abc")) {
            mvc.perform(get(expPath + "?" + badQuery).header("Authorization", auth(userA)))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.error.code").value("VALIDATION_ERROR"));
        }
    }

    @Test
    void enforcesCrossMatchIsolationAuthorizationAndCancelledMatchSemantics() throws Exception {
        String prodPath = "/api/v1/matches/" + matchId + "/messages";
        String expPath = "/api/v1/experimental/matches/" + matchId + "/messages";

        String body = mvc.perform(post(prodPath)
                        .header("Authorization", auth(userA))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"content\":\"secret-match-1\",\"idempotency_key\":" + ThreadLocalRandom.current().nextInt() + "}"))
                .andExpect(status().isCreated())
                .andReturn().getResponse().getContentAsString();
        long msgId = JSON.readTree(body).get("id").asLong();

        // Second match with outsider cannot leak match 1's messages via after cursor
        swipes.swipe(userA, new SwipeRequest(outsider, "like"));
        Long otherMatch = swipes.swipe(outsider, new SwipeRequest(userA, "like")).match().id();
        mvc.perform(get("/api/v1/experimental/matches/" + otherMatch + "/messages?after=" + (msgId - 1))
                        .header("Authorization", auth(outsider)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.items").isEmpty());

        // Unauthenticated -> 401; non-participant -> 403; non-existent user -> 401
        mvc.perform(get(expPath + "?after=0")).andExpect(status().isUnauthorized());
        mvc.perform(get(expPath + "?after=0").header("Authorization", auth(outsider)))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.error.code").value("MATCH_FORBIDDEN"));
        mvc.perform(get(expPath + "?after=0").header("Authorization", "Bearer " + jwt.issue(999_999L)))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.error.code").value("USER_NOT_FOUND"));

        // After unmatch, reads return 404 while DB history remains durable
        mvc.perform(delete("/api/v1/matches/" + matchId).header("Authorization", auth(userA)))
                .andExpect(status().isNoContent());
        mvc.perform(get(expPath + "?after=0").header("Authorization", auth(userB)))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.error.code").value("MATCH_NOT_FOUND"));
        assertThat(jdbc.queryForObject("select count(*) from messages where match_id = ?", Long.class, matchId))
                .isEqualTo(1L);
    }

    private Long createUser(String prefix) {
        return users.saveAndFlush(User.builder()
                .email(prefix + "@example.com")
                .name(prefix)
                .bio("bio")
                .passwordHash("unused")
                .build()).getId();
    }

    private String auth(Long id) {
        return "Bearer " + jwt.issue(id);
    }
}
