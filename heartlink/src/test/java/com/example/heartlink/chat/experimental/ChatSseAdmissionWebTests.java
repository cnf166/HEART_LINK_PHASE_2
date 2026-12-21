package com.example.heartlink.chat.experimental;

import com.example.heartlink.chat.ChatService;
import com.example.heartlink.common.admission.DatabaseAdmission;
import com.example.heartlink.common.admission.DatabaseAdmissionConfig;
import com.example.heartlink.common.security.JwtAuthFilter;
import com.example.heartlink.common.security.JwtService;
import com.example.heartlink.common.security.SecurityConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.request;

@WebMvcTest(
        controllers = ChatExperimentStreamController.class,
        properties = {
                "app.chat-experiment.mode=sse",
                "app.db-admission.enabled=true",
                "app.db-admission.reserved-non-swipe-slots=1",
                "app.rate-limit.enabled=false"
        }
)
@Import({
        ChatExperimentConfig.class,
        ChatHintStream.class,
        DatabaseAdmissionConfig.class,
        SecurityConfig.class,
        JwtService.class,
        JwtAuthFilter.class,
        ChatSseAdmissionWebTests.HikariTestConfiguration.class
})
class ChatSseAdmissionWebTests {

    @Autowired MockMvc mvc;
    @Autowired DatabaseAdmission admission;
    @Autowired JwtService jwtService;
    @Autowired ChatHintStream hintStream;
    @MockitoBean ChatService chatService;

    @Test
    void releasesDatabaseAdmissionPermitImmediatelyOnSseAsyncHandoff() throws Exception {
        String auth = "Bearer " + jwtService.issue(42L);
        try {
            // Pool maximum is 2: opening 3 concurrent SSE streams must NOT exhaust the 2 DB permits
            for (int i = 0; i < 3; i++) {
                mvc.perform(get("/api/v1/experimental/chat/stream")
                                .header("Authorization", auth)
                                .header("Accept", "text/event-stream"))
                        .andExpect(request().asyncStarted());
            }
            // All 2 DB admission permits must remain available while the 3 SSE streams are held open
            var lease1 = admission.tryAcquire(DatabaseAdmission.RequestClass.OTHER_DATABASE_HTTP);
            var lease2 = admission.tryAcquire(DatabaseAdmission.RequestClass.OTHER_DATABASE_HTTP);
            assertThat(lease1).isPresent();
            assertThat(lease2).isPresent();
            lease1.orElseThrow().close();
            lease2.orElseThrow().close();
        } finally {
            hintStream.shutdown();
        }
    }

    @TestConfiguration
    static class HikariTestConfiguration {
        @Bean
        HikariDataSource dataSource() {
            HikariDataSource dataSource = new HikariDataSource();
            dataSource.setMaximumPoolSize(2);
            return dataSource;
        }
    }
}
