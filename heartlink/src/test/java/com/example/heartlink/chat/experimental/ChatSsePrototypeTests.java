package com.example.heartlink.chat.experimental;

import com.example.heartlink.common.security.JwtService;
import com.example.heartlink.entity.User;
import com.example.heartlink.repository.UserRepository;
import com.example.heartlink.swipe.SwipeService;
import com.example.heartlink.swipe.dto.SwipeRequest;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.security.Keys;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.jdbc.core.JdbcTemplate;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.io.BufferedReader;
import java.util.UUID;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

@EnabledIfEnvironmentVariable(named = "HEARTLINK_DB_TESTS", matches = "true")
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "spring.datasource.url=jdbc:postgresql://localhost:55432/heartlink_test",
                "spring.datasource.username=postgres",
                "spring.datasource.password=test",
                "spring.jpa.hibernate.ddl-auto=create-drop",
                "app.jwt.secret=issue11-sse-test-secret-32-bytes-ok!",
                "app.rate-limit.enabled=false",
                "app.chat-experiment.mode=sse",
                "app.chat-experiment.sse-heartbeat-interval-ms=60000"
        }
)
class ChatSsePrototypeTests {

    private static final String TEST_SECRET = "issue11-sse-test-secret-32-bytes-ok!";
    private static final JsonMapper JSON = JsonMapper.builder().build();

    @LocalServerPort int port;
    @Autowired JwtService jwt;
    @Autowired UserRepository users;
    @Autowired SwipeService swipes;
    @Autowired JdbcTemplate jdbc;

    HttpClient http;
    Long userA;
    Long userB;
    Long userC;
    Long matchAB;
    Long matchCB;

    @BeforeEach
    void setUp() {
        http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
        jdbc.update("delete from refresh_tokens");
        jdbc.update("delete from notifications");
        jdbc.update("delete from chat_idempotency_keys");
        jdbc.update("delete from messages");
        jdbc.update("delete from matches");
        jdbc.update("delete from pair_likes");
        jdbc.update("delete from swipes");
        jdbc.update("delete from users");
        userA = createUser("sse-a");
        userB = createUser("sse-b");
        userC = createUser("sse-c");
        swipes.swipe(userA, new SwipeRequest(userB, "like"));
        matchAB = swipes.swipe(userB, new SwipeRequest(userA, "like")).match().id();
        swipes.swipe(userC, new SwipeRequest(userB, "like"));
        matchCB = swipes.swipe(userB, new SwipeRequest(userC, "like")).match().id();
    }

    @Test
    void enforcesAuthenticationAndHeadersOnChatHintStream() throws Exception {
        // Missing token -> 401
        HttpResponse<String> noAuth = http.send(
                HttpRequest.newBuilder(uri("/api/v1/experimental/chat/stream")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(noAuth.statusCode()).isEqualTo(401);

        // Expired token -> 401
        String expired = Jwts.builder()
                .subject(userB.toString())
                .issuedAt(Date.from(Instant.now().minusSeconds(120)))
                .expiration(Date.from(Instant.now().minusSeconds(60)))
                .signWith(Keys.hmacShaKeyFor(TEST_SECRET.getBytes(StandardCharsets.UTF_8)))
                .compact();
        HttpResponse<String> expiredRes = http.send(
                HttpRequest.newBuilder(uri("/api/v1/experimental/chat/stream"))
                        .header("Authorization", "Bearer " + expired).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(expiredRes.statusCode()).isEqualTo(401);

        // Non-existent user -> 401 USER_NOT_FOUND
        HttpResponse<String> missingUser = http.send(
                HttpRequest.newBuilder(uri("/api/v1/experimental/chat/stream"))
                        .header("Authorization", "Bearer " + jwt.issue(999_999L)).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(missingUser.statusCode()).isEqualTo(401);
        assertThat(JSON.readTree(missingUser.body()).at("/error/code").asText()).isEqualTo("USER_NOT_FOUND");

        // Valid token -> 200 text/event-stream + required anti-buffering headers
        try (SseClient client = openStream("/api/v1/experimental/chat/stream", userB)) {
            assertThat(client.statusCode()).isEqualTo(200);
            assertThat(client.header("content-type")).contains("text/event-stream");
            assertThat(client.header("cache-control")).contains("no-cache");
            assertThat(client.header("x-accel-buffering")).isEqualTo("no");
            assertThat(client.awaitConnected(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void multiplexesPureHintsAcrossMatchesTriggersCursorCatchUpAndKeepsNotificationsIndependent() throws Exception {
        try (SseClient chatStreamB = openStream("/api/v1/experimental/chat/stream", userB);
             SseClient notifStreamB = openStream("/api/v1/notifications/stream", userB)) {
            assertThat(chatStreamB.awaitConnected(5, TimeUnit.SECONDS)).isTrue();
            assertThat(notifStreamB.awaitConnected(5, TimeUnit.SECONDS)).isTrue();

            long msg1 = sendMessage(userA, matchAB, "top-secret-alpha");
            long msg2 = sendMessage(userC, matchCB, "top-secret-gamma");

            SseFrame hint1 = chatStreamB.nextEvent(5, TimeUnit.SECONDS);
            SseFrame hint2 = chatStreamB.nextEvent(5, TimeUnit.SECONDS);
            assertThat(hint1).isNotNull();
            assertThat(hint2).isNotNull();

            // Pure hints: event=message.created, id=<messageId>, data={match_id, message_id} ONLY
            Map<Long, Long> hintedByMatch = new LinkedHashMap<>();
            for (SseFrame frame : List.of(hint1, hint2)) {
                assertThat(frame.event()).isEqualTo("message.created");
                JsonNode payload = JSON.readTree(frame.data());
                assertThat(payload.size()).isEqualTo(2);
                assertThat(payload.has("match_id")).isTrue();
                assertThat(payload.has("message_id")).isTrue();
                assertThat(payload.has("content")).isFalse();
                assertThat(payload.has("sender_id")).isFalse();
                assertThat(frame.id()).isEqualTo(String.valueOf(payload.get("message_id").asLong()));
                hintedByMatch.put(payload.get("match_id").asLong(), payload.get("message_id").asLong());
            }
            assertThat(hintedByMatch).containsEntry(matchAB, msg1).containsEntry(matchCB, msg2);
            assertThat(chatStreamB.rawTranscript()).doesNotContain("top-secret-alpha").doesNotContain("top-secret-gamma");

            // Notification stream remains independent (zero events triggered by chat sends)
            assertThat(notifStreamB.nextEvent(300, TimeUnit.MILLISECONDS)).isNull();

            // Recipient catches up durable text via forward cursor
            List<JsonNode> abItems = drainForward(userB, matchAB, 0L, 50);
            List<JsonNode> cbItems = drainForward(userB, matchCB, 0L, 50);
            assertThat(abItems).singleElement().satisfies(item -> {
                assertThat(item.get("id").asLong()).isEqualTo(msg1);
                assertThat(item.get("content").asText()).isEqualTo("top-secret-alpha");
            });
            assertThat(cbItems).singleElement().satisfies(item -> {
                assertThat(item.get("id").asLong()).isEqualTo(msg2);
                assertThat(item.get("content").asText()).isEqualTo("top-secret-gamma");
            });
        }
    }

    @Test
    void commitsBeforeEmitNeverEmitsOnRollbackAndPersistsDespiteDisconnect() throws Exception {
        try (SseClient chatStreamB = openStream("/api/v1/experimental/chat/stream", userB)) {
            assertThat(chatStreamB.awaitConnected(5, TimeUnit.SECONDS)).isTrue();

            // Force DB failure inside send transaction -> rollback -> zero rows, zero SSE hints
            jdbc.execute("alter table messages add constraint test_reject_msg check (id < 0)");
            try {
                HttpResponse<String> failed = postMessage(userA, matchAB, "must-rollback");
                assertThat(failed.statusCode()).isGreaterThanOrEqualTo(500);
                assertThat(chatStreamB.nextEvent(400, TimeUnit.MILLISECONDS)).isNull();
                assertThat(jdbc.queryForObject("select count(*) from messages", Long.class)).isZero();
            } finally {
                jdbc.execute("alter table messages drop constraint test_reject_msg");
            }
        }

        // With recipient completely disconnected, send still succeeds and persists durably
        long committedId = sendMessage(userA, matchAB, "durable-while-offline");
        assertThat(jdbc.queryForObject("select count(*) from messages where id = ?", Long.class, committedId))
                .isEqualTo(1L);
    }

    @Test
    void recoversAllOfflineMessagesAcrossMultiplePagesAndDeduplicatesDuplicateHints() throws Exception {
        ClientView view = new ClientView();
        // Initial message delivered while connected
        try (SseClient streamB = openStream("/api/v1/experimental/chat/stream", userB)) {
            assertThat(streamB.awaitConnected(5, TimeUnit.SECONDS)).isTrue();
            long firstId = sendMessage(userA, matchAB, "initial-0");
            SseFrame hint = streamB.nextEvent(5, TimeUnit.SECONDS);
            assertThat(hint).isNotNull();
            view.catchUp(userB, matchAB, this);
            assertThat(view.visibleIds()).containsExactly(firstId);
            assertThat(view.duplicateVisibleRenders()).isZero();
        }

        // Recipient is now disconnected while 56 messages (> max page limit 50) commit
        List<Long> expectedIds = new ArrayList<>(view.visibleIds());
        for (int i = 1; i <= 56; i++) {
            expectedIds.add(sendMessage(userA, matchAB, "offline-" + i));
        }

        // Reconnect, trigger unconditional forward catch-up, AND replay duplicate/stale hints
        try (SseClient reconnected = openStream("/api/v1/experimental/chat/stream", userB)) {
            assertThat(reconnected.awaitConnected(5, TimeUnit.SECONDS)).isTrue();
            view.catchUp(userB, matchAB, this);

            // Simulate duplicate hint arrival for already-seen IDs and overlapping catch-up
            view.onHint(expectedIds.get(5), userB, matchAB, this);
            view.onHint(expectedIds.getLast(), userB, matchAB, this);

            // Live message after reconnect arrives normally
            long afterReconnectId = sendMessage(userA, matchAB, "after-reconnect");
            expectedIds.add(afterReconnectId);
            SseFrame liveHint = reconnected.nextEvent(5, TimeUnit.SECONDS);
            assertThat(liveHint).isNotNull();
            view.onHint(afterReconnectId, userB, matchAB, this);
        }

        assertThat(view.visibleIds()).containsExactlyElementsOf(expectedIds);
        assertThat(view.duplicateVisibleRenders()).isZero();
    }

    @Test
    void preservesUnmatchRaceSemanticsAndMonotonicIdsUnderConcurrency() throws Exception {
        // 1. Concurrent sends on same match -> strictly monotonic IDs, zero skipped IDs on after reads
        int concurrentSends = 16;
        CyclicBarrier sendBarrier = new CyclicBarrier(concurrentSends);
        List<Long> committedIds = new CopyOnWriteArrayList<>();
        try (ExecutorService pool = Executors.newFixedThreadPool(concurrentSends)) {
            List<Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < concurrentSends; i++) {
                final int idx = i;
                futures.add(pool.submit(() -> {
                    sendBarrier.await(5, TimeUnit.SECONDS);
                    committedIds.add(sendMessage(idx % 2 == 0 ? userA : userB, matchAB, "conc-" + idx));
                    return null;
                }));
            }
            for (Future<?> f : futures) {
                f.get(15, TimeUnit.SECONDS);
            }
        }
        List<Long> drained = drainForward(userB, matchAB, 0L, 50).stream()
                .map(node -> node.get("id").asLong()).toList();
        assertThat(drained).isSorted();
        assertThat(drained).containsExactlyInAnyOrderElementsOf(committedIds);

        // 2. Concurrent send vs unmatch race: zero 201 after completed DELETE, zero 5xx, catch-up returns 404
        AtomicLong unmatchCompletedNs = new AtomicLong(Long.MAX_VALUE);
        AtomicInteger acceptedAfterUnmatch = new AtomicInteger();
        AtomicInteger badStatuses = new AtomicInteger();
        try (SseClient streamB = openStream("/api/v1/experimental/chat/stream", userB);
             ExecutorService pool = Executors.newFixedThreadPool(5)) {
            assertThat(streamB.awaitConnected(5, TimeUnit.SECONDS)).isTrue();
            CyclicBarrier raceGate = new CyclicBarrier(5);
            Future<?> unmatcher = pool.submit(() -> {
                raceGate.await(5, TimeUnit.SECONDS);
                HttpResponse<String> del = http.send(
                        HttpRequest.newBuilder(uri("/api/v1/matches/" + matchAB))
                                .header("Authorization", auth(userA))
                                .DELETE().build(),
                        HttpResponse.BodyHandlers.ofString());
                assertThat(del.statusCode()).isEqualTo(204);
                unmatchCompletedNs.set(System.nanoTime());
                return null;
            });
            List<Future<?>> senders = new ArrayList<>();
            for (int w = 0; w < 4; w++) {
                final int worker = w;
                senders.add(pool.submit(() -> {
                    raceGate.await(5, TimeUnit.SECONDS);
                    for (int k = 0; k < 5; k++) {
                        long startedNs = System.nanoTime();
                        HttpResponse<String> res = postMessage(worker % 2 == 0 ? userA : userB, matchAB, "race-" + worker + "-" + k);
                        int code = res.statusCode();
                        if (code != 201 && code != 404) {
                            badStatuses.incrementAndGet();
                        }
                        if (code == 201 && startedNs > unmatchCompletedNs.get()) {
                            acceptedAfterUnmatch.incrementAndGet();
                        }
                    }
                    return null;
                }));
            }
            unmatcher.get(15, TimeUnit.SECONDS);
            for (Future<?> s : senders) {
                s.get(15, TimeUnit.SECONDS);
            }
        }
        assertThat(badStatuses.get()).isZero();
        assertThat(acceptedAfterUnmatch.get()).isZero();

        // Catch-up after unmatch returns 404 MATCH_NOT_FOUND while DB history remains preserved
        HttpResponse<String> afterUnmatch = http.send(
                HttpRequest.newBuilder(uri("/api/v1/experimental/matches/" + matchAB + "/messages?after=0"))
                        .header("Authorization", auth(userB)).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(afterUnmatch.statusCode()).isEqualTo(404);
        assertThat(JSON.readTree(afterUnmatch.body()).at("/error/code").asText()).isEqualTo("MATCH_NOT_FOUND");
        assertThat(jdbc.queryForObject("select count(*) from messages where match_id = ?", Long.class, matchAB))
                .isGreaterThanOrEqualTo((long) concurrentSends);
    }

    private URI uri(String path) {
        return URI.create("http://127.0.0.1:" + port + path);
    }

    private String auth(Long id) {
        return "Bearer " + jwt.issue(id);
    }

    private Long createUser(String prefix) {
        return users.saveAndFlush(User.builder()
                .email(prefix + "@example.com")
                .name(prefix)
                .bio("bio")
                .passwordHash("unused")
                .build()).getId();
    }

    private HttpResponse<String> postMessage(Long senderId, Long matchId, String content) throws Exception {
        return http.send(
                HttpRequest.newBuilder(uri("/api/v1/matches/" + matchId + "/messages"))
                        .header("Authorization", auth(senderId))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString("{\"content\":\"" + content + "\",\"idempotency_key\":\"" + UUID.randomUUID() + "\"}"))
                        .build(),
                HttpResponse.BodyHandlers.ofString());
    }

    private long sendMessage(Long senderId, Long matchId, String content) throws Exception {
        HttpResponse<String> response = postMessage(senderId, matchId, content);
        assertThat(response.statusCode()).isEqualTo(201);
        return JSON.readTree(response.body()).get("id").asLong();
    }

    List<JsonNode> drainForward(Long userId, Long matchId, long afterId, int limit) throws Exception {
        List<JsonNode> all = new ArrayList<>();
        long cursor = afterId;
        while (true) {
            HttpResponse<String> res = http.send(
                    HttpRequest.newBuilder(uri("/api/v1/experimental/matches/" + matchId + "/messages?after=" + cursor + "&limit=" + limit))
                            .header("Authorization", auth(userId)).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(res.statusCode()).isEqualTo(200);
            JsonNode page = JSON.readTree(res.body());
            for (JsonNode item : page.get("items")) {
                all.add(item);
            }
            JsonNode nextAfter = page.get("next_after");
            if (nextAfter == null || nextAfter.isNull()) {
                break;
            }
            cursor = nextAfter.asLong();
        }
        return all;
    }

    private SseClient openStream(String path, Long userId) throws Exception {
        HttpRequest req = HttpRequest.newBuilder(uri(path))
                .header("Authorization", auth(userId))
                .header("Accept", "text/event-stream")
                .GET().build();
        HttpResponse<InputStream> response = http.send(req, HttpResponse.BodyHandlers.ofInputStream());
        return new SseClient(response);
    }

    private record SseFrame(String id, String event, String data) {}

    private static final class ClientView {
        private final LinkedHashMap<Long, JsonNode> visible = new LinkedHashMap<>();
        private long lastSeenId = 0L;
        private int duplicateRenders = 0;

        void catchUp(Long userId, Long matchId, ChatSsePrototypeTests driver) throws Exception {
            for (JsonNode item : driver.drainForward(userId, matchId, lastSeenId, 50)) {
                long id = item.get("id").asLong();
                if (visible.containsKey(id)) {
                    duplicateRenders++;
                } else {
                    visible.put(id, item);
                }
                lastSeenId = Math.max(lastSeenId, id);
            }
        }

        void onHint(long messageId, Long userId, Long matchId, ChatSsePrototypeTests driver) throws Exception {
            if (messageId <= lastSeenId) {
                return;
            }
            catchUp(userId, matchId, driver);
        }

        List<Long> visibleIds() { return List.copyOf(visible.keySet()); }
        int duplicateVisibleRenders() { return duplicateRenders; }
    }

    private static final class SseClient implements AutoCloseable {
        private final HttpResponse<InputStream> response;
        private final BlockingQueue<SseFrame> events = new LinkedBlockingQueue<>();
        private final StringBuilder raw = new StringBuilder();
        private final java.util.concurrent.CountDownLatch connected = new java.util.concurrent.CountDownLatch(1);
        private final Thread reader;

        SseClient(HttpResponse<InputStream> response) {
            this.response = response;
            this.reader = new Thread(this::readLoop, "test-sse-reader");
            this.reader.setDaemon(true);
            this.reader.start();
        }

        int statusCode() { return response.statusCode(); }

        String header(String name) {
            return response.headers().firstValue(name).orElse("");
        }

        boolean awaitConnected(long timeout, TimeUnit unit) throws InterruptedException {
            return connected.await(timeout, unit);
        }

        SseFrame nextEvent(long timeout, TimeUnit unit) throws InterruptedException {
            return events.poll(timeout, unit);
        }

        synchronized String rawTranscript() { return raw.toString(); }

        private void readLoop() {
            try (BufferedReader br = new BufferedReader(new InputStreamReader(response.body(), StandardCharsets.UTF_8))) {
                String id = null;
                String event = null;
                StringBuilder data = new StringBuilder();
                String line;
                while ((line = br.readLine()) != null) {
                    synchronized (this) { raw.append(line).append('\n'); }
                    if (line.startsWith(":")) {
                        if (line.contains("connected")) {
                            connected.countDown();
                        }
                        continue;
                    }
                    if (line.isEmpty()) {
                        if (id != null || event != null || !data.isEmpty()) {
                            events.offer(new SseFrame(id, event, data.toString()));
                            id = null;
                            event = null;
                            data.setLength(0);
                        }
                        continue;
                    }
                    if (line.startsWith("id:")) {
                        id = line.substring(3).trim();
                    } else if (line.startsWith("event:")) {
                        event = line.substring(6).trim();
                    } else if (line.startsWith("data:")) {
                        if (!data.isEmpty()) data.append('\n');
                        data.append(line.substring(5).trim());
                    }
                }
            } catch (Exception ignored) {
                // Closed by test
            }
        }

        @Override
        public void close() throws Exception {
            response.body().close();
            reader.interrupt();
        }
    }
}
