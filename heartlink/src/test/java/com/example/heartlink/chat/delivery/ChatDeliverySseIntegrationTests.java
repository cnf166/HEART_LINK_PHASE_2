package com.example.heartlink.chat.delivery;

import java.util.concurrent.ThreadLocalRandom;

import com.example.heartlink.chat.ChatService;
import com.example.heartlink.chat.dto.SendMessageRequest;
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
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

@EnabledIfEnvironmentVariable(named = "HEARTLINK_DB_TESTS", matches = "true")
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "spring.datasource.url=jdbc:postgresql://localhost:55432/heartlink_test",
                "spring.datasource.username=postgres",
                "spring.datasource.password=test",
                "spring.jpa.hibernate.ddl-auto=create-drop",
                "app.jwt.secret=issue12-sse-it-secret-32-bytes-key!!",
                "app.rate-limit.enabled=false",
                "app.chat-delivery.sse-enabled=true",
                "app.chat-delivery.sse-max-connections-per-user=5",
                "app.chat-delivery.sse-max-total-connections=8",
                "app.chat-delivery.sse-max-frames-per-write-callback=16",
                "app.chat-delivery.sse-max-pending-matches-per-connection=64",
                "app.chat-delivery.sse-send-stall-timeout-ms=1000",
                "app.chat-delivery.sse-heartbeat-interval-ms=500",
                "app.chat-delivery.sse-watchdog-interval-ms=200"
        }
)
class ChatDeliverySseIntegrationTests {

    private static final JsonMapper JSON = JsonMapper.builder().build();

    @LocalServerPort int port;
    @Autowired JwtService jwt;
    @Autowired UserRepository users;
    @Autowired SwipeService swipes;
    @Autowired ChatService chatService;
    @Autowired ChatStreamRegistry registry;
    @Autowired JdbcTemplate jdbc;
    @Autowired PlatformTransactionManager transactionManager;

    private final List<RawSseClient> openClients = new ArrayList<>();
    private final HttpClient http = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5))
            .build();

    @BeforeEach
    void setUp() {
        closeOpenClients();
        registry.shutdown();
        jdbc.update("delete from refresh_tokens");
        jdbc.update("delete from notifications");
        jdbc.update("delete from messages");
        jdbc.update("delete from matches");
        jdbc.update("delete from pair_likes");
        jdbc.update("delete from swipes");
        jdbc.update("delete from users");
    }

    @AfterEach
    void tearDown() {
        closeOpenClients();
        registry.shutdown();
    }

    @Test
    void deliversPureHintsToBothSenderAndRecipientAfterCommitAndNeverOnRollback() throws Exception {
        Long userA = createUser("sse-both-a");
        Long userB = createUser("sse-both-b");
        Long matchId = createMatch(userA, userB);

        // Unauthenticated stream rejected with 401
        HttpResponse<String> unauth = http.send(
                HttpRequest.newBuilder(uri("/api/v1/chat/stream")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(unauth.statusCode()).isEqualTo(401);

        // Open sender device 2 and recipient streams
        Long userC = createUser("sse-both-c");
        Long secondMatchId = createMatch(userA, userC);
        RawSseClient senderDev2 = connectSse(userA, null, 0);
        RawSseClient recipient = connectSse(userB, null, 0);
        assertThat(senderDev2.statusLine).contains("200");
        assertThat(recipient.statusLine).contains("200");

        // Rolled-back transaction must NEVER emit a hint
        TransactionTemplate tx = new TransactionTemplate(transactionManager);
        try {
            tx.executeWithoutResult(status -> {
                chatService.send(userA, matchId, new SendMessageRequest("rolled-back-secret", ThreadLocalRandom.current().nextInt()));
                status.setRollbackOnly();
            });
        } catch (RuntimeException ignored) {
            // Expected rollback
        }

        // Send a committed message on match 1 -> both sender's 2nd device AND recipient receive pure hint
        int key1 = ThreadLocalRandom.current().nextInt();
        HttpResponse<String> sent = sendMessage(userA, matchId, "top-secret-chat-body", key1);
        assertThat(sent.statusCode()).isEqualTo(201);
        long committedId = JSON.readTree(sent.body()).get("id").asLong();

        // Idempotent retry with the same key replays 201 and must NOT emit a duplicate SSE hint
        HttpResponse<String> replay = sendMessage(userA, matchId, "top-secret-chat-body", key1);
        assertThat(replay.statusCode()).isEqualTo(201);
        assertThat(JSON.readTree(replay.body()).get("id").asLong()).isEqualTo(committedId);

        SseEvent senderEvent = senderDev2.readEvent(5000);
        SseEvent recipientEvent = recipient.readEvent(5000);

        for (SseEvent ev : List.of(senderEvent, recipientEvent)) {
            assertThat(ev.name).isEqualTo("message.created");
            assertThat(ev.id).isEqualTo(Long.toString(committedId));
            assertThat(ev.data).doesNotContain("top-secret-chat-body").doesNotContain("rolled-back-secret");
            JsonNode payload = JSON.readTree(ev.data);
            assertThat(payload.get("match_id").asLong()).isEqualTo(matchId);
            assertThat(payload.get("message_id").asLong()).isEqualTo(committedId);
            assertThat(payload.size()).isEqualTo(2);
        }

        // Same single per-member stream for userA also multiplexes live hints from a 2nd active match
        HttpResponse<String> secondMatchSent = sendMessage(userC, secondMatchId, "second-match-secret");
        assertThat(secondMatchSent.statusCode()).isEqualTo(201);
        long secondMsgId = JSON.readTree(secondMatchSent.body()).get("id").asLong();
        SseEvent multiplexed = senderDev2.readEvent(5000);
        JsonNode multiplexedPayload = JSON.readTree(multiplexed.data);
        assertThat(multiplexedPayload.get("match_id").asLong()).isEqualTo(secondMatchId);
        assertThat(multiplexedPayload.get("message_id").asLong()).isEqualTo(secondMsgId);
    }

    @Test
    void recoversMissedMessagesAcrossMultipleMatchesViaForwardCursorAndEnforcesUnmatch() throws Exception {
        Long userA = createUser("sse-rec-a");
        Long userB = createUser("sse-rec-b");
        Long userC = createUser("sse-rec-c");
        Long match1 = createMatch(userA, userB);
        Long match2 = createMatch(userA, userC);

        // Connect userA, receive one live hint on match1, then disconnect
        RawSseClient stream1 = connectSse(userA, null, 0);
        long m1First = JSON.readTree(sendMessage(userB, match1, "m1-1").body()).get("id").asLong();
        SseEvent ev1 = stream1.readEvent(5000);
        assertThat(ev1.id).isEqualTo(Long.toString(m1First));

        Map<Long, Long> lastSeenByMatch = new LinkedHashMap<>();
        Map<Long, Map<Long, String>> visibleByMatch = new LinkedHashMap<>();
        catchUpMatch(userA, match1, lastSeenByMatch, visibleByMatch);
        catchUpMatch(userA, match2, lastSeenByMatch, visibleByMatch);
        assertThat(visibleByMatch.get(match1)).containsOnlyKeys(m1First);

        // Disconnect userA; send messages on BOTH matches while offline
        stream1.close();
        long m1Second = JSON.readTree(sendMessage(userB, match1, "m1-2").body()).get("id").asLong();
        long m1Third = JSON.readTree(sendMessage(userB, match1, "m1-3").body()).get("id").asLong();
        long m2First = JSON.readTree(sendMessage(userC, match2, "m2-1").body()).get("id").asLong();
        long m2Second = JSON.readTree(sendMessage(userC, match2, "m2-2").body()).get("id").asLong();

        // Reconnect passing a stale Last-Event-ID — recovery must use per-match forward cursor from PostgreSQL
        RawSseClient stream2 = connectSse(userA, Long.toString(m1First), 0);
        assertThat(stream2.statusLine).contains("200");

        catchUpMatch(userA, match1, lastSeenByMatch, visibleByMatch);
        catchUpMatch(userA, match2, lastSeenByMatch, visibleByMatch);
        // Repeating catch-up (e.g. duplicate hint) must not create duplicates
        catchUpMatch(userA, match1, lastSeenByMatch, visibleByMatch);

        assertThat(visibleByMatch.get(match1).keySet()).containsExactly(m1First, m1Second, m1Third);
        assertThat(visibleByMatch.get(match2).keySet()).containsExactly(m2First, m2Second);

        // Unmatch match1 -> further reads and sends return 404 (zero hints emitted), while durable rows remain in PostgreSQL
        HttpResponse<String> unmatchResp = http.send(
                HttpRequest.newBuilder(uri("/api/v1/matches/" + match1))
                        .header("Authorization", "Bearer " + jwt.issue(userB))
                        .DELETE().build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(unmatchResp.statusCode()).isEqualTo(204);

        HttpResponse<String> postUnmatchSend = sendMessage(userB, match1, "must-fail-after-unmatch");
        assertThat(postUnmatchSend.statusCode()).isEqualTo(404);

        HttpResponse<String> afterUnmatchRead = http.send(
                HttpRequest.newBuilder(uri("/api/v1/matches/" + match1 + "/messages?after=" + m1First))
                        .header("Authorization", "Bearer " + jwt.issue(userA))
                        .GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(afterUnmatchRead.statusCode()).isEqualTo(404);
        assertThat(jdbc.queryForObject("select count(*) from messages where match_id = ?", Long.class, match1))
                .isEqualTo(3L);

        // Subsequent message on match2 still delivers on stream2 with no stray hint from rejected match1 send
        long m2Third = JSON.readTree(sendMessage(userC, match2, "m2-3").body()).get("id").asLong();
        SseEvent postUnmatchEv = stream2.readEvent(5000);
        assertThat(JSON.readTree(postUnmatchEv.data).get("match_id").asLong()).isEqualTo(match2);
        assertThat(JSON.readTree(postUnmatchEv.data).get("message_id").asLong()).isEqualTo(m2Third);
    }

    @Test
    void enforcesPerMemberCapOldestEvictionGlobal503AndAsyncListenerCleanup() throws Exception {
        Long userA = createUser("sse-cap-a");
        Long userB = createUser("sse-cap-b");
        Long userC = createUser("sse-cap-c");

        // Open 5 streams for userA (per-member limit = 5)
        List<RawSseClient> userAStreams = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            userAStreams.add(connectSse(userA, null, 0));
        }
        assertThat(registry.activeConnectionCount()).isEqualTo(5);

        // Opening 6th stream for userA evicts oldest (#0) cleanly
        long beforeEvictions = registry.evictedCapacityCount();
        userAStreams.add(connectSse(userA, null, 0));
        assertThat(registry.evictedCapacityCount()).isEqualTo(beforeEvictions + 1);
        assertThat(registry.activeConnectionCount()).isEqualTo(5);
        // Oldest socket reaches EOF
        assertThat(userAStreams.getFirst().readUntilEofWithin(2000)).isTrue();

        // Fill remaining 3 global slots with userB (global limit = 8)
        for (int i = 0; i < 3; i++) {
            connectSse(userB, null, 0);
        }
        assertThat(registry.activeConnectionCount()).isEqualTo(8);

        // 9th distinct-user connection rejected with 503 SERVICE_BUSY and Retry-After: 5
        HttpResponse<String> busy = http.send(
                HttpRequest.newBuilder(uri("/api/v1/chat/stream"))
                        .header("Authorization", "Bearer " + jwt.issue(userC))
                        .GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(busy.statusCode()).isEqualTo(503);
        assertThat(busy.headers().firstValue("Retry-After")).contains("5");
        assertThat(JSON.readTree(busy.body()).get("error").get("code").asText()).isEqualTo("SERVICE_BUSY");

        // Closing all clients triggers AsyncListener cleanup via Tomcat
        closeOpenClients();
        awaitZeroConnections();
    }

    @Test
    void fourStalledTcpConnectionsOnEmbeddedTomcatCannotPreventFifthHealthyConnectionFromReceivingEvent()
            throws Exception {
        Long sender = createUser("sse-stall-sender");
        List<Long> slowUsers = new ArrayList<>();
        List<Long> slowMatches = new ArrayList<>();
        List<RawSseClient> slowSockets = new ArrayList<>();

        // Open 4 slow TCP connections with tiny SO_RCVBUF, read :connected, then STOP reading completely
        for (int i = 1; i <= 4; i++) {
            Long slowUser = createUser("sse-stall-slow-" + i);
            Long matchId = createMatch(sender, slowUser);
            slowUsers.add(slowUser);
            slowMatches.add(matchId);
            slowSockets.add(connectSse(slowUser, null, 4096));
        }

        // Open 5th healthy client
        Long healthyUser = createUser("sse-stall-healthy");
        Long healthyMatch = createMatch(sender, healthyUser);
        RawSseClient healthyClient = connectSse(healthyUser, null, 0);

        // Drive real TCP/Tomcat write backpressure on the 4 non-reading sockets until kernel + Tomcat buffers saturate
        long beforeBackpressure = registry.backpressureTransitions();
        long beforeEvictions = registry.evictedStalledCount() + registry.evictedOverflowCount();
        long fillDeadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        long seq = 10_000L;
        while (System.nanoTime() < fillDeadline
                && (registry.backpressureTransitions() - beforeBackpressure) < 4
                && (registry.evictedStalledCount() + registry.evictedOverflowCount() - beforeEvictions) < 4) {
            for (int m = 0; m < 32; m++) {
                long msgId = seq++;
                for (int i = 0; i < 4; i++) {
                    registry.onMessageCommitted(new ChatMessageCommitted(
                            slowMatches.get(i) + (m * 1000L), msgId, sender, slowUsers.get(i)));
                }
            }
            Thread.yield();
        }
        assertThat((registry.backpressureTransitions() - beforeBackpressure)
                + (registry.evictedStalledCount() + registry.evictedOverflowCount() - beforeEvictions))
                .as("Expected the 4 non-reading sockets to hit real Servlet non-blocking backpressure or overflow")
                .isGreaterThanOrEqualTo(4L);

        // Also commit one real durable message to each of the 4 slow matches
        List<Long> slowCommittedIds = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            HttpResponse<String> r = sendMessage(sender, slowMatches.get(i), "durable-for-slow-" + i);
            assertThat(r.statusCode()).isEqualTo(201);
            slowCommittedIds.add(JSON.readTree(r.body()).get("id").asLong());
        }

        // Immediately send a real message to the 5th healthy client and verify prompt delivery (< 2s)
        long startNanos = System.nanoTime();
        HttpResponse<String> healthySend = sendMessage(sender, healthyMatch, "fast-for-healthy");
        assertThat(healthySend.statusCode()).isEqualTo(201);
        long healthyMsgId = JSON.readTree(healthySend.body()).get("id").asLong();

        SseEvent healthyEvent = healthyClient.readEvent(2000);
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
        assertThat(healthyEvent.name).isEqualTo("message.created");
        assertThat(healthyEvent.id).isEqualTo(Long.toString(healthyMsgId));
        assertThat(elapsedMs).isLessThan(2000L);

        // Wait briefly for watchdog to evict all 4 backpressured slow connections while keeping healthy socket open
        long evictDeadline = System.nanoTime() + Duration.ofSeconds(3).toNanos();
        while (registry.activeConnectionCount() > 1 && System.nanoTime() < evictDeadline) {
            Thread.sleep(50);
        }
        assertThat(registry.activeConnectionCount()).isEqualTo(1);
        assertThat(registry.evictedStalledCount() + registry.evictedOverflowCount() - beforeEvictions)
                .as("All 4 stalled connections must be evicted by watchdog or pending-work overflow")
                .isGreaterThanOrEqualTo(4L);

        // Even if the 4 slow clients missed hints or were evicted, every durable message is in PostgreSQL via after=0
        for (int i = 0; i < 4; i++) {
            HttpResponse<String> catchUp = http.send(
                    HttpRequest.newBuilder(uri("/api/v1/matches/" + slowMatches.get(i) + "/messages?after=0"))
                            .header("Authorization", "Bearer " + jwt.issue(slowUsers.get(i)))
                            .GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(catchUp.statusCode()).isEqualTo(200);
            JsonNode items = JSON.readTree(catchUp.body()).get("items");
            assertThat(items.size()).isEqualTo(1);
            assertThat(items.get(0).get("id").asLong()).isEqualTo(slowCommittedIds.get(i));
        }
    }

    private void awaitZeroConnections() throws InterruptedException {
        // Trigger a heartbeat sweep so closed sockets detect EOF quickly
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (registry.activeConnectionCount() > 0 && System.nanoTime() < deadline) {
            registry.heartbeatAndSweep();
            Thread.sleep(50);
        }
        assertThat(registry.activeConnectionCount()).isZero();
    }

    private void catchUpMatch(Long userId,
                              Long matchId,
                              Map<Long, Long> lastSeenByMatch,
                              Map<Long, Map<Long, String>> visibleByMatch) throws Exception {
        long cursor = lastSeenByMatch.getOrDefault(matchId, 0L);
        Map<Long, String> visible = visibleByMatch.computeIfAbsent(matchId, ignored -> new LinkedHashMap<>());
        while (true) {
            HttpResponse<String> resp = http.send(
                    HttpRequest.newBuilder(uri("/api/v1/matches/" + matchId + "/messages?after=" + cursor + "&limit=50"))
                            .header("Authorization", "Bearer " + jwt.issue(userId))
                            .GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(resp.statusCode()).isEqualTo(200);
            JsonNode body = JSON.readTree(resp.body());
            for (JsonNode item : body.get("items")) {
                long id = item.get("id").asLong();
                visible.putIfAbsent(id, item.get("content").asText());
                if (id > cursor) {
                    cursor = id;
                }
            }
            lastSeenByMatch.put(matchId, cursor);
            if (body.get("next_after").isNull()) {
                break;
            }
            cursor = body.get("next_after").asLong();
        }
    }

    private HttpResponse<String> sendMessage(Long senderId, Long matchId, String content) throws Exception {
        return sendMessage(senderId, matchId, content, ThreadLocalRandom.current().nextInt());
    }

    private HttpResponse<String> sendMessage(Long senderId, Long matchId, String content, int idempotencyKey)
            throws Exception {
        return http.send(
                HttpRequest.newBuilder(uri("/api/v1/matches/" + matchId + "/messages"))
                        .header("Authorization", "Bearer " + jwt.issue(senderId))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString(
                                "{\"content\":\"" + content + "\",\"idempotency_key\":" + idempotencyKey + "}"))
                        .build(),
                HttpResponse.BodyHandlers.ofString());
    }

    private RawSseClient connectSse(Long userId, String lastEventId, int receiveBufferBytes) throws IOException {
        Socket socket = new Socket();
        if (receiveBufferBytes > 0) {
            socket.setReceiveBufferSize(receiveBufferBytes);
        }
        socket.connect(new java.net.InetSocketAddress("127.0.0.1", port), 5000);
        socket.setSoTimeout(5000);

        StringBuilder req = new StringBuilder();
        req.append("GET /api/v1/chat/stream HTTP/1.1\r\n");
        req.append("Host: localhost:").append(port).append("\r\n");
        req.append("Authorization: Bearer ").append(jwt.issue(userId)).append("\r\n");
        req.append("Accept: text/event-stream\r\n");
        if (lastEventId != null) {
            req.append("Last-Event-ID: ").append(lastEventId).append("\r\n");
        }
        req.append("\r\n");
        OutputStream out = socket.getOutputStream();
        out.write(req.toString().getBytes(StandardCharsets.UTF_8));
        out.flush();

        BufferedReader reader = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
        String statusLine = reader.readLine();
        String line;
        while ((line = reader.readLine()) != null && !line.isEmpty()) {
            // Drain HTTP response headers
        }
        // Read initial :connected and retry: 3000 frame (chunked transfer encoding lines skipped automatically)
        String connectedLine = readNextNonChunkLine(reader);
        assertThat(connectedLine).isEqualTo(":connected");
        String retryLine = readNextNonChunkLine(reader);
        assertThat(retryLine).isEqualTo("retry: 3000");

        RawSseClient client = new RawSseClient(socket, reader, statusLine);
        openClients.add(client);
        return client;
    }

    private static String readNextNonChunkLine(BufferedReader reader) throws IOException {
        String line;
        while ((line = reader.readLine()) != null) {
            if (line.isEmpty() || line.matches("^[0-9a-fA-F]+$")) {
                continue;
            }
            return line;
        }
        return null;
    }

    private void closeOpenClients() {
        for (RawSseClient client : openClients) {
            client.close();
        }
        openClients.clear();
    }

    private URI uri(String path) {
        return URI.create("http://127.0.0.1:" + port + path);
    }

    private Long createUser(String prefix) {
        return users.saveAndFlush(User.builder()
                .email(prefix + "@example.com")
                .name(prefix)
                .bio("bio")
                .passwordHash("unused")
                .build()).getId();
    }

    private Long createMatch(Long a, Long b) {
        swipes.swipe(a, new SwipeRequest(b, "like"));
        return swipes.swipe(b, new SwipeRequest(a, "like")).match().id();
    }

    private record SseEvent(String id, String name, String data) {
    }

    private static final class RawSseClient implements AutoCloseable {
        final Socket socket;
        final BufferedReader reader;
        final String statusLine;

        RawSseClient(Socket socket, BufferedReader reader, String statusLine) {
            this.socket = socket;
            this.reader = reader;
            this.statusLine = statusLine;
        }

        SseEvent readEvent(int timeoutMs) throws IOException {
            socket.setSoTimeout(timeoutMs);
            String id = null;
            String name = null;
            String data = null;
            String line;
            while ((line = reader.readLine()) != null) {
                if (line.matches("^[0-9a-fA-F]+$")) {
                    continue;
                }
                if (line.isEmpty()) {
                    if (data != null) {
                        return new SseEvent(id, name, data);
                    }
                    continue;
                }
                if (line.startsWith(":")) {
                    continue;
                }
                if (line.startsWith("id:")) {
                    id = line.substring(3).trim();
                } else if (line.startsWith("event:")) {
                    name = line.substring(6).trim();
                } else if (line.startsWith("data:")) {
                    data = line.substring(5).trim();
                }
            }
            throw new IOException("EOF before SSE event arrived");
        }

        boolean readUntilEofWithin(int timeoutMs) throws IOException {
            socket.setSoTimeout(timeoutMs);
            try {
                String line;
                while ((line = reader.readLine()) != null) {
                    if ("0".equals(line.trim())) {
                        return true;
                    }
                }
                return true;
            } catch (IOException timeoutOrReset) {
                return false;
            }
        }

        @Override
        public void close() {
            try {
                socket.close();
            } catch (IOException ignored) {
            }
        }
    }
}
