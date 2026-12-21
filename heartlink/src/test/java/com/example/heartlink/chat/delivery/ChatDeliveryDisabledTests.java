package com.example.heartlink.chat.delivery;

import com.example.heartlink.chat.experimental.ChatExperimentProperties;
import com.example.heartlink.common.security.JwtAuthFilter;
import com.example.heartlink.common.security.JwtService;
import com.example.heartlink.entity.User;
import com.example.heartlink.repository.UserRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@EnabledIfEnvironmentVariable(named = "HEARTLINK_DB_TESTS", matches = "true")
@SpringBootTest(properties = {
        "spring.datasource.url=jdbc:postgresql://localhost:55432/heartlink_test",
        "spring.datasource.username=postgres",
        "spring.datasource.password=test",
        "spring.jpa.hibernate.ddl-auto=create-drop",
        "app.jwt.secret=issue12-disabled-test-secret-32-bytes",
        "app.rate-limit.enabled=false"
})
class ChatDeliveryDisabledTests {

    @Autowired WebApplicationContext context;
    @Autowired JwtAuthFilter filter;
    @Autowired JwtService jwt;
    @Autowired UserRepository users;
    @Autowired JdbcTemplate jdbc;
    @Autowired ChatDeliveryProperties properties;

    MockMvc mvc;
    Long userA;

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
        userA = users.saveAndFlush(User.builder()
                .email("delivery-disabled@example.com")
                .name("delivery-disabled")
                .bio("bio")
                .passwordHash("unused")
                .build()).getId();
    }

    @Test
    void defaultProductionSseIsDisabledAndReturns503WithRetryAfter() throws Exception {
        assertThat(properties.sseEnabled()).isFalse();
        assertThat(properties.sseDisabledRetryAfterSeconds()).isEqualTo(60);
        assertThat(properties.sseMaxConnectionsPerUser()).isEqualTo(5);
        assertThat(properties.sseMaxTotalConnections()).isEqualTo(2000);
        assertThat(properties.sseMaxFramesPerWriteCallback()).isEqualTo(16);
        assertThat(properties.sseMaxPendingMatchesPerConnection()).isEqualTo(64);
        assertThat(properties.sseSendStallTimeoutMs()).isEqualTo(5000);
        assertThat(properties.sseHeartbeatIntervalMs()).isEqualTo(15000);
        assertThat(properties.sseWatchdogIntervalMs()).isEqualTo(2000);

        // Unauthenticated requests are still rejected by JwtAuthFilter before stream handler
        mvc.perform(get("/api/v1/chat/stream"))
                .andExpect(status().isUnauthorized());

        // Authenticated request gets deterministic rollback signal 503 CHAT_STREAM_DISABLED
        mvc.perform(get("/api/v1/chat/stream")
                        .header("Authorization", "Bearer " + jwt.issue(userA)))
                .andExpect(status().isServiceUnavailable())
                .andExpect(header().string("Retry-After", "60"))
                .andExpect(jsonPath("$.error.code").value("CHAT_STREAM_DISABLED"));
    }

    @Test
    void rejectsInvalidPropertiesAndConflictingExperimentalSseConfiguration() {
        assertThatThrownBy(() -> new ChatDeliveryProperties(true, 0, 5, 2000, 16, 64, 5000, 15000, 2000))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ChatDeliveryProperties(true, 60, 0, 2000, 16, 64, 5000, 15000, 2000))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ChatDeliveryProperties(true, 60, 5, 0, 16, 64, 5000, 15000, 2000))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ChatDeliveryProperties(true, 60, 10, 5, 16, 64, 5000, 15000, 2000))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ChatDeliveryProperties(true, 60, 5, 2000, 0, 64, 5000, 15000, 2000))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ChatDeliveryProperties(true, 60, 5, 2000, 16, 0, 5000, 15000, 2000))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ChatDeliveryProperties(true, 60, 5, 2000, 16, 64, 0, 15000, 2000))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ChatDeliveryProperties(true, 60, 5, 2000, 16, 64, 5000, 0, 2000))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ChatDeliveryProperties(true, 60, 5, 2000, 16, 64, 5000, 15000, 0))
                .isInstanceOf(IllegalArgumentException.class);

        ChatDeliveryProperties prodSse = new ChatDeliveryProperties(true, 60, 5, 2000, 16, 64, 5000, 15000, 2000);
        ChatExperimentProperties expSse = new ChatExperimentProperties(ChatExperimentProperties.Mode.SSE, 64, 1, 15000);
        assertThatThrownBy(() -> ChatDeliveryConfig.validateNoConflictingSseConfiguration(prodSse, expSse))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("app.chat-delivery.sse-enabled");
    }
}
