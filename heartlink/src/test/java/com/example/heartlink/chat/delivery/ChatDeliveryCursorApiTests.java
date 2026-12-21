package com.example.heartlink.chat.delivery;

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
import java.util.UUID;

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
        "app.jwt.secret=issue12-cursor-test-secret-32-bytes!",
        "app.rate-limit.enabled=false"
})
class ChatDeliveryCursorApiTests {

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
        jdbc.update("delete from chat_idempotency_keys");
        jdbc.update("delete from messages");
        jdbc.update("delete from matches");
        jdbc.update("delete from pair_likes");
        jdbc.update("delete from swipes");
        jdbc.update("delete from users");
        userA = createUser("prod-cursor-a");
        userB = createUser("prod-cursor-b");
        outsider = createUser("prod-cursor-c");
        swipes.swipe(userA, new SwipeRequest(userB, "like"));
        matchId = swipes.swipe(userB, new SwipeRequest(userA, "like")).match().id();
    }

    @Test
    void productionEndpointSupportsForwardCursorAscendingCatchUpAndNullableNextAfter() throws Exception {
        String path = "/api/v1/matches/" + matchId + "/messages";

        // Empty match supports after=0 and consistently serializes nullable next_before & next_after
        mvc.perform(get(path + "?after=0&limit=5").header("Authorization", auth(userB)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.items").isEmpty())
                .andExpect(jsonPath("$.next_before").value(nullValue()))
                .andExpect(jsonPath("$.next_after").value(nullValue()));

        // Send 7 messages
        List<Long> committedIds = new ArrayList<>();
        for (int i = 1; i <= 7; i++) {
            String body = mvc.perform(post(path)
                            .header("Authorization", auth(i % 2 == 1 ? userA : userB))
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"content\":\"msg-" + i + "\",\"idempotency_key\":\"" + UUID.randomUUID() + "\"}"))
                    .andExpect(status().isCreated())
                    .andReturn().getResponse().getContentAsString();
            committedIds.add(JSON.readTree(body).get("id").asLong());
        }

        // Complete forward catch-up across multiple pages with limit=3
        List<Long> observed = new ArrayList<>();
        long cursor = 0;
        while (true) {
            String body = mvc.perform(get(path + "?after=" + cursor + "&limit=3")
                            .header("Authorization", auth(userB)))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.next_before").value(nullValue()))
                    .andReturn().getResponse().getContentAsString();
            JsonNode tree = JSON.readTree(body);
            for (JsonNode item : tree.get("items")) {
                observed.add(item.get("id").asLong());
            }
            if (tree.get("next_after").isNull()) {
                break;
            }
            cursor = tree.get("next_after").asLong();
        }
        assertThat(observed).containsExactlyElementsOf(committedIds);
        assertThat(new LinkedHashSet<>(observed)).hasSize(committedIds.size());

        // Idle forward poll returns empty list and null cursors
        mvc.perform(get(path + "?after=" + committedIds.getLast() + "&limit=5")
                        .header("Authorization", auth(userB)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.items").isEmpty())
                .andExpect(jsonPath("$.next_before").value(nullValue()))
                .andExpect(jsonPath("$.next_after").value(nullValue()));
    }

    @Test
    void preservesBackwardPaginationRejectsSimultaneousCursorsAndEnforcesMatchAuthorization() throws Exception {
        String path = "/api/v1/matches/" + matchId + "/messages";
        List<Long> ids = new ArrayList<>();
        for (int i = 1; i <= 4; i++) {
            String body = mvc.perform(post(path)
                            .header("Authorization", auth(userA))
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"content\":\"m-" + i + "\",\"idempotency_key\":\"" + UUID.randomUUID() + "\"}"))
                    .andExpect(status().isCreated())
                    .andReturn().getResponse().getContentAsString();
            ids.add(JSON.readTree(body).get("id").asLong());
        }

        // Backward pagination unchanged + nullable next_after present
        mvc.perform(get(path + "?limit=2").header("Authorization", auth(userB)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.items[0].id").value(ids.get(3)))
                .andExpect(jsonPath("$.items[1].id").value(ids.get(2)))
                .andExpect(jsonPath("$.next_before").value(ids.get(2)))
                .andExpect(jsonPath("$.next_after").value(nullValue()));

        mvc.perform(get(path + "?before=" + ids.get(2) + "&limit=2").header("Authorization", auth(userB)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.items[0].id").value(ids.get(1)))
                .andExpect(jsonPath("$.items[1].id").value(ids.get(0)))
                .andExpect(jsonPath("$.next_before").value(nullValue()))
                .andExpect(jsonPath("$.next_after").value(nullValue()));

        // Simultaneous before and after rejected
        mvc.perform(get(path + "?before=" + ids.get(3) + "&after=" + ids.get(0))
                        .header("Authorization", auth(userB)))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error.code").value("VALIDATION_ERROR"));

        // Negative after rejected
        mvc.perform(get(path + "?after=-1").header("Authorization", auth(userB)))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error.code").value("VALIDATION_ERROR"));

        // Outsider forbidden
        mvc.perform(get(path + "?after=0").header("Authorization", auth(outsider)))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.error.code").value("MATCH_FORBIDDEN"));

        // Cross-match cursor isolation
        Long userD = createUser("prod-cursor-d");
        swipes.swipe(userA, new SwipeRequest(userD, "like"));
        Long otherMatchId = swipes.swipe(userD, new SwipeRequest(userA, "like")).match().id();
        mvc.perform(get("/api/v1/matches/" + otherMatchId + "/messages?after=" + ids.get(0))
                        .header("Authorization", auth(userA)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.items").isEmpty());

        // Cancelled match blocks forward cursor reads
        mvc.perform(delete("/api/v1/matches/" + matchId).header("Authorization", auth(userA)))
                .andExpect(status().isNoContent());
        mvc.perform(get(path + "?after=0").header("Authorization", auth(userB)))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.error.code").value("MATCH_NOT_FOUND"));
    }

    private String auth(Long userId) {
        return "Bearer " + jwt.issue(userId);
    }

    private Long createUser(String prefix) {
        return users.saveAndFlush(User.builder()
                .email(prefix + "@example.com")
                .name(prefix)
                .bio("bio")
                .passwordHash("unused")
                .build()).getId();
    }
}
