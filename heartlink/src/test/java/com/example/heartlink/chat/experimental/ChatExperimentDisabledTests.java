package com.example.heartlink.chat.experimental;

import com.example.heartlink.common.security.JwtAuthFilter;
import java.util.UUID;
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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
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
        "app.jwt.secret=issue11-disabled-test-secret-32-bytes",
        "app.rate-limit.enabled=false"
})
class ChatExperimentDisabledTests {

    @Autowired WebApplicationContext context;
    @Autowired JwtAuthFilter filter;
    @Autowired JwtService jwt;
    @Autowired UserRepository users;
    @Autowired SwipeService swipes;
    @Autowired JdbcTemplate jdbc;
    @Autowired ChatExperimentProperties properties;

    MockMvc mvc;
    Long userA;
    Long userB;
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
        userA = createUser("disabled-a");
        userB = createUser("disabled-b");
        swipes.swipe(userA, new SwipeRequest(userB, "like"));
        matchId = swipes.swipe(userB, new SwipeRequest(userA, "like")).match().id();
    }

    @Test
    void defaultModeIsDisabledAndPreservesProductionPollingWithoutExperimentalEndpoints() throws Exception {
        assertThat(properties.mode()).isEqualTo(ChatExperimentProperties.Mode.DISABLED);
        assertThat(context.getBeanNamesForType(ChatExperimentController.class)).isEmpty();
        assertThat(context.getBeanNamesForType(ChatExperimentStreamController.class)).isEmpty();
        assertThat(context.getBeanNamesForType(ChatHintStream.class)).isEmpty();

        String authA = "Bearer " + jwt.issue(userA);
        mvc.perform(post("/api/v1/matches/" + matchId + "/messages")
                        .header("Authorization", authA)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"content\":\"baseline message\",\"idempotency_key\":\"" + UUID.randomUUID() + "\"}"))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.content").value("baseline message"));

        mvc.perform(get("/api/v1/matches/" + matchId + "/messages")
                        .header("Authorization", authA))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.items.length()").value(1))
                .andExpect(jsonPath("$.next_before").value(org.hamcrest.Matchers.nullValue()))
                .andExpect(jsonPath("$.next_after").value(org.hamcrest.Matchers.nullValue()));

        mvc.perform(get("/api/v1/experimental/matches/" + matchId + "/messages?after=0")
                        .header("Authorization", authA))
                .andExpect(status().isNotFound());

        mvc.perform(get("/api/v1/experimental/chat/stream")
                        .header("Authorization", authA))
                .andExpect(status().isNotFound());
    }

    @Test
    void rejectsInvalidExperimentalConfigurationValues() {
        assertThatThrownBy(() -> new ChatExperimentProperties(null, 64, 1, 15000))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ChatExperimentProperties(ChatExperimentProperties.Mode.SSE, 0, 1, 15000))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ChatExperimentProperties(ChatExperimentProperties.Mode.SSE, 64, 0, 15000))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ChatExperimentProperties(ChatExperimentProperties.Mode.SSE, 64, 1, 0))
                .isInstanceOf(IllegalArgumentException.class);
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
