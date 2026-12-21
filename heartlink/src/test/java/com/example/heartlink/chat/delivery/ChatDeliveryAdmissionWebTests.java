package com.example.heartlink.chat.delivery;

import com.example.heartlink.common.security.JwtService;
import com.example.heartlink.entity.User;
import com.example.heartlink.repository.UserRepository;
import com.example.heartlink.swipe.SwipeService;
import com.example.heartlink.swipe.dto.SwipeRequest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.jdbc.core.JdbcTemplate;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies that Servlet 6 non-blocking SSE connections on {@code GET /api/v1/chat/stream}
 * release their {@code DatabaseAdmission} lease immediately upon controller return and do
 * not hold DB connections or admission slots for the lifetime of the stream.
 */
@EnabledIfEnvironmentVariable(named = "HEARTLINK_DB_TESTS", matches = "true")
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "spring.datasource.url=jdbc:postgresql://localhost:55432/heartlink_test",
                "spring.datasource.username=postgres",
                "spring.datasource.password=test",
                "spring.datasource.hikari.maximum-pool-size=3",
                "spring.jpa.hibernate.ddl-auto=create-drop",
                "app.jwt.secret=issue12-admission-secret-32-bytes!!",
                "app.rate-limit.enabled=false",
                "app.db-admission.enabled=true",
                "app.db-admission.reserved-non-swipe-slots=1",
                "app.chat-delivery.sse-enabled=true",
                "app.chat-delivery.sse-max-connections-per-user=5",
                "app.chat-delivery.sse-max-total-connections=20"
        }
)
class ChatDeliveryAdmissionWebTests {

    @LocalServerPort int port;
    @Autowired JwtService jwt;
    @Autowired UserRepository users;
    @Autowired SwipeService swipes;
    @Autowired ChatStreamRegistry registry;
    @Autowired JdbcTemplate jdbc;

    private final List<Socket> sockets = new ArrayList<>();
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();

    @BeforeEach
    void setUp() {
        closeSockets();
        jdbc.update("delete from refresh_tokens");
        jdbc.update("delete from notifications");
        jdbc.update("delete from chat_idempotency_keys");
        jdbc.update("delete from messages");
        jdbc.update("delete from matches");
        jdbc.update("delete from pair_likes");
        jdbc.update("delete from swipes");
        jdbc.update("delete from users");
    }

    @AfterEach
    void tearDown() {
        closeSockets();
    }

    @Test
    void openNonBlockingChatStreamsDoNotHoldDatabaseAdmissionLeasesOrPoolConnections() throws Exception {
        Long userA = createUser("adm-a");
        Long userB = createUser("adm-b");
        swipes.swipe(userA, new SwipeRequest(userB, "like"));
        Long matchId = swipes.swipe(userB, new SwipeRequest(userA, "like")).match().id();

        // Open 5 live SSE streams (> Hikari maximum-pool-size=3 and > total DB admission slots=3)
        for (int i = 0; i < 5; i++) {
            sockets.add(openSseSocket(userA));
        }
        assertThat(registry.activeConnectionCount()).isEqualTo(5);

        // Concurrent DB-backed message read must succeed (200 OK), proving leases were released
        HttpResponse<String> resp = http.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/api/v1/matches/" + matchId + "/messages?after=0"))
                        .header("Authorization", "Bearer " + jwt.issue(userB))
                        .GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(resp.statusCode()).isEqualTo(200);
    }

    private Socket openSseSocket(Long userId) throws IOException {
        Socket socket = new Socket();
        socket.connect(new InetSocketAddress("127.0.0.1", port), 5000);
        socket.setSoTimeout(5000);
        String req = "GET /api/v1/chat/stream HTTP/1.1\r\n"
                + "Host: localhost:" + port + "\r\n"
                + "Authorization: Bearer " + jwt.issue(userId) + "\r\n"
                + "Accept: text/event-stream\r\n\r\n";
        socket.getOutputStream().write(req.getBytes(StandardCharsets.UTF_8));
        socket.getOutputStream().flush();

        BufferedReader reader = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
        assertThat(reader.readLine()).contains("200");
        String line;
        while ((line = reader.readLine()) != null && !line.isEmpty()) {
            // Drain headers
        }
        while ((line = reader.readLine()) != null) {
            if (":connected".equals(line)) {
                break;
            }
        }
        return socket;
    }

    private void closeSockets() {
        for (Socket s : sockets) {
            try {
                s.close();
            } catch (IOException ignored) {
            }
        }
        sockets.clear();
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
