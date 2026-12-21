package com.example.heartlink;

import java.util.concurrent.ThreadLocalRandom;

import com.example.heartlink.chat.ChatService;
import com.example.heartlink.chat.dto.SendMessageRequest;
import com.example.heartlink.common.error.ApiException;
import com.example.heartlink.common.security.JwtAuthFilter;
import com.example.heartlink.common.security.JwtService;
import com.example.heartlink.match.MatchService;
import com.example.heartlink.entity.User;
import com.example.heartlink.repository.UserRepository;
import com.example.heartlink.swipe.SwipeService;
import com.example.heartlink.swipe.dto.SwipeRequest;
import com.example.heartlink.swipe.dto.SwipeResponse;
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

import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

/** Opt-in: uses only the disposable PostgreSQL instance in docker-compose.test.yml. */
@EnabledIfEnvironmentVariable(named = "HEARTLINK_DB_TESTS", matches = "true")
@SpringBootTest(properties = {
        "spring.datasource.url=jdbc:postgresql://localhost:55432/heartlink_test",
        "spring.datasource.username=postgres", "spring.datasource.password=test",
        "spring.jpa.hibernate.ddl-auto=create-drop",
        "app.jwt.secret=phase1-test-secret-at-least-32-bytes-long",
        "app.rate-limit.enabled=false"
})
class Phase1ApiTests {
    @Autowired WebApplicationContext context;
    @Autowired JwtAuthFilter filter;
    @Autowired JwtService jwt;
    @Autowired UserRepository users;
    @Autowired SwipeService swipes;
    @Autowired ChatService chat;
    @Autowired MatchService matchService;
    @Autowired JdbcTemplate jdbc;
    MockMvc mvc;
    Long a;
    Long b;
    Long c;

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
        a = user("a");
        b = user("b");
        c = user("c");
    }

    private Long user(String name) {
        return users.saveAndFlush(User.builder().email(name + "@example.com")
                .name(name).bio("bio").passwordHash("unused-in-token-auth-tests").build()).getId();
    }

    private String auth(Long id) { return "Bearer " + jwt.issue(id); }

    @Test
    void chatPersistsBothSidesPaginatesAndClosesOnUnmatch() throws Exception {
        swipes.swipe(a, new SwipeRequest(b, "like"));
        Long matchId = swipes.swipe(b, new SwipeRequest(a, "like")).match().id();
        String path = "/api/v1/matches/" + matchId + "/messages";
        mvc.perform(get(path).header("Authorization", auth(a)))
                .andExpect(status().isOk()).andExpect(jsonPath("$.items").isEmpty());
        mvc.perform(post(path).header("Authorization", auth(a)).contentType(MediaType.APPLICATION_JSON)
                        .content("{\"content\":\"Chào bạn!\",\"idempotency_key\":" + ThreadLocalRandom.current().nextInt() + "}"))
                .andExpect(status().isCreated()).andExpect(jsonPath("$.sender_id").value(a.intValue()))
                .andExpect(jsonPath("$.content").value("Chào bạn!"))
                .andExpect(jsonPath("$.created_at").isString());
        Long firstId = jdbc.queryForObject("select min(id) from messages", Long.class);
        mvc.perform(post(path).header("Authorization", auth(b)).contentType(MediaType.APPLICATION_JSON)
                        .content("{\"content\":\"Rất vui được làm quen\",\"idempotency_key\":" + ThreadLocalRandom.current().nextInt() + "}"))
                .andExpect(status().isCreated()).andExpect(jsonPath("$.sender_id").value(b.intValue()));
        Long latestId = jdbc.queryForObject("select max(id) from messages", Long.class);
        mvc.perform(get(path + "?limit=1").header("Authorization", auth(a)))
                .andExpect(status().isOk()).andExpect(jsonPath("$.items[0].id").value(latestId.intValue()))
                .andExpect(jsonPath("$.items.length()").value(1))
                .andExpect(jsonPath("$.next_before").value(latestId.intValue()));
        mvc.perform(get(path + "?limit=1&before=" + latestId).header("Authorization", auth(b)))
                .andExpect(status().isOk()).andExpect(jsonPath("$.items[0].id").value(firstId.intValue()))
                .andExpect(content().string(org.hamcrest.Matchers.containsString("\"next_before\":null")));
        swipes.swipe(a, new SwipeRequest(c, "like"));
        Long otherMatch = swipes.swipe(c, new SwipeRequest(a, "like")).match().id();
        mvc.perform(get("/api/v1/matches/" + otherMatch + "/messages?before=" + latestId)
                        .header("Authorization", auth(c)))
                .andExpect(status().isOk()).andExpect(jsonPath("$.items").isEmpty());
        mvc.perform(get(path).header("Authorization", auth(c))).andExpect(status().isForbidden());
        mvc.perform(post(path).header("Authorization", auth(c)).contentType(MediaType.APPLICATION_JSON)
                        .content("{\"content\":\"not allowed\",\"idempotency_key\":" + ThreadLocalRandom.current().nextInt() + "}"))
                .andExpect(status().isForbidden());
        mvc.perform(delete("/api/v1/matches/" + matchId).header("Authorization", auth(a)))
                .andExpect(status().isNoContent());
        mvc.perform(get(path).header("Authorization", auth(b))).andExpect(status().isNotFound());
        mvc.perform(post(path).header("Authorization", auth(a)).contentType(MediaType.APPLICATION_JSON)
                        .content("{\"content\":\"too late\",\"idempotency_key\":" + ThreadLocalRandom.current().nextInt() + "}"))
                .andExpect(status().isNotFound());
        assertThat(count("messages")).isEqualTo(2);
    }

    @Test
    void chatRequiresTokenAndValidatesBodyAndPagination() throws Exception {
        swipes.swipe(a, new SwipeRequest(b, "like"));
        Long matchId = swipes.swipe(b, new SwipeRequest(a, "like")).match().id();
        String path = "/api/v1/matches/" + matchId + "/messages";
        mvc.perform(get(path)).andExpect(status().isUnauthorized());
        mvc.perform(post(path).contentType(MediaType.APPLICATION_JSON).content("{\"content\":\"hi\",\"idempotency_key\":" + ThreadLocalRandom.current().nextInt() + "}"))
                .andExpect(status().isUnauthorized());
        for (String body : new String[]{"{}", "null", "{", "{\"content\":null}",
                "{\"content\":\"   \"}", "{\"content\":\"" + "x".repeat(2001) + "\"}",
                "{\"content\":\"hi\"}", "{\"content\":\"hi\",\"idempotency_key\":\"not-a-uuid\"}"}) {
            mvc.perform(post(path).header("Authorization", auth(a)).contentType(MediaType.APPLICATION_JSON).content(body))
                    .andExpect(status().isBadRequest()).andExpect(jsonPath("$.error.code").value("VALIDATION_ERROR"));
        }
        for (String query : new String[]{"limit=0", "limit=51", "limit=abc", "before=0", "before=-1", "before=abc"}) {
            mvc.perform(get(path + "?" + query).header("Authorization", auth(a)))
                    .andExpect(status().isBadRequest()).andExpect(jsonPath("$.error.code").value("VALIDATION_ERROR"));
        }
        mvc.perform(get("/api/v1/matches/9223372036854775807/messages").header("Authorization", auth(a)))
                .andExpect(status().isNotFound());
        mvc.perform(post(path).header("Authorization", auth(a)).contentType(MediaType.APPLICATION_JSON)
                        .content("{\"content\":\"" + "x".repeat(2000) + "\",\"idempotency_key\":" + ThreadLocalRandom.current().nextInt() + "}"))
                .andExpect(status().isCreated());
        assertThat(count("messages")).isEqualTo(1);
    }

    @Test
    void chatRetryReplaysOriginalMessageAndRejectsReusedKey() throws Exception {
        swipes.swipe(a, new SwipeRequest(b, "like"));
        Long matchId = swipes.swipe(b, new SwipeRequest(a, "like")).match().id();
        swipes.swipe(a, new SwipeRequest(c, "like"));
        Long otherMatch = swipes.swipe(c, new SwipeRequest(a, "like")).match().id();
        int key = ThreadLocalRandom.current().nextInt();
        String path = "/api/v1/matches/" + matchId + "/messages";
        String body = "{\"content\":\"hi\",\"idempotency_key\":" + key + "}";
        String first = mvc.perform(post(path).header("Authorization", auth(a)).contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().isCreated()).andReturn().getResponse().getContentAsString();
        mvc.perform(post(path).header("Authorization", auth(a)).contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().isCreated()).andExpect(content().json(first, true));
        mvc.perform(post(path).header("Authorization", auth(a)).contentType(MediaType.APPLICATION_JSON)
                        .content("{\"content\":\"changed\",\"idempotency_key\":" + key + "}"))
                .andExpect(status().isConflict()).andExpect(jsonPath("$.error.code").value("IDEMPOTENCY_KEY_CONFLICT"));
        mvc.perform(post("/api/v1/matches/" + otherMatch + "/messages").header("Authorization", auth(a))
                        .contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().isConflict());
        assertThat(count("messages")).isEqualTo(1);
        // Keys are per user: the other participant may use the same key for a new message.
        mvc.perform(post(path).header("Authorization", auth(b)).contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().isCreated()).andExpect(jsonPath("$.sender_id").value(b.intValue()));
        assertThat(count("messages")).isEqualTo(2);
        mvc.perform(delete("/api/v1/matches/" + matchId).header("Authorization", auth(a)))
                .andExpect(status().isNoContent());
        mvc.perform(post(path).header("Authorization", auth(a)).contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().isNotFound());
    }

    @Test
    void concurrentSendsWithSameKeyCreateOneMessage() throws Exception {
        swipes.swipe(a, new SwipeRequest(b, "like"));
        Long matchId = swipes.swipe(b, new SwipeRequest(a, "like")).match().id();
        var request = new SendMessageRequest("hi", ThreadLocalRandom.current().nextInt());
        int threads = 8;
        var gate = new CyclicBarrier(threads);
        try (var pool = Executors.newFixedThreadPool(threads)) {
            var results = new java.util.ArrayList<java.util.concurrent.Future<Long>>();
            for (int i = 0; i < threads; i++) {
                results.add(pool.submit(() -> { gate.await(5, TimeUnit.SECONDS); return chat.send(a, matchId, request).id(); }));
            }
            var ids = new java.util.HashSet<Long>();
            for (var r : results) ids.add(r.get(30, TimeUnit.SECONDS));
            assertThat(ids).hasSize(1);
        }
        assertThat(count("messages")).isEqualTo(1);
    }

    @Test
    void sendRacingUnmatchEitherCommitsBeforeItOrLeavesNothing() throws Exception {
        var others = java.util.stream.IntStream.range(0, 20).mapToObj(i -> user("u" + i)).toList();
        var matchIds = new java.util.ArrayList<Long>();
        for (Long other : others) {
            swipes.swipe(a, new SwipeRequest(other, "like"));
            matchIds.add(swipes.swipe(other, new SwipeRequest(a, "like")).match().id());
        }
        var requests = others.stream().map(o -> new SendMessageRequest("hi", ThreadLocalRandom.current().nextInt())).toList();
        var gate = new CyclicBarrier(others.size() * 2);
        var sent = new java.util.ArrayList<java.util.concurrent.Future<Boolean>>();
        var cancelled = new java.util.ArrayList<java.util.concurrent.Future<?>>();
        try (var pool = Executors.newFixedThreadPool(others.size() * 2)) {
            for (int i = 0; i < others.size(); i++) {
                Long other = others.get(i), matchId = matchIds.get(i);
                var request = requests.get(i);
                sent.add(pool.submit(() -> {
                    gate.await(5, TimeUnit.SECONDS);
                    try { chat.send(a, matchId, request); return true; }
                    catch (ApiException e) { assertThat(e.getCode()).isEqualTo("MATCH_NOT_FOUND"); return false; }
                }));
                cancelled.add(pool.submit(() -> { gate.await(5, TimeUnit.SECONDS); matchService.cancel(other, matchId); return null; }));
            }
            for (var f : cancelled) f.get(30, TimeUnit.SECONDS);
        }
        long committed = 0;
        for (var f : sent) committed += f.get(30, TimeUnit.SECONDS) ? 1 : 0;
        // Each send either committed before the unmatch or left no message.
        assertThat(count("messages")).isEqualTo(committed);
        assertThat(jdbc.queryForObject("select count(*) from matches where status = 'ACTIVE'", Long.class)).isZero();
        for (int i = 0; i < others.size(); i++) {
            Long matchId = matchIds.get(i);
            var request = requests.get(i);
            assertThatThrownBy(() -> chat.send(a, matchId, request)).isInstanceOf(ApiException.class)
                    .extracting(e -> ((ApiException) e).getCode()).isEqualTo("MATCH_NOT_FOUND");
        }
    }

    @Test
    void failedSendLeavesNoKeySoRetryCanSend() {
        swipes.swipe(a, new SwipeRequest(b, "like"));
        Long matchId = swipes.swipe(b, new SwipeRequest(a, "like")).match().id();
        var request = new SendMessageRequest("hi", ThreadLocalRandom.current().nextInt());
        jdbc.execute("alter table messages add constraint test_reject_message check (id < 0)");
        try {
            assertThatThrownBy(() -> chat.send(a, matchId, request))
                    .isInstanceOf(org.springframework.dao.DataIntegrityViolationException.class);
        } finally {
            jdbc.execute("alter table messages drop constraint test_reject_message");
        }
        chat.send(a, matchId, request);
        assertThat(count("messages")).isEqualTo(1);
    }

    @Test
    void recommendationsExcludeSelfAndBothActionsButKeepIncomingLikes() throws Exception {
        swipes.swipe(b, new SwipeRequest(a, "like"));
        mvc.perform(get("/api/v1/recommendations").header("Authorization", auth(a)))
                .andExpect(status().isOk()).andExpect(jsonPath("$.items.length()").value(2))
                .andExpect(jsonPath("$.items[0].id").value(b.intValue()))
                .andExpect(jsonPath("$.items[0].email").doesNotExist())
                .andExpect(jsonPath("$.items[0].passwordHash").doesNotExist());
        swipes.swipe(a, new SwipeRequest(b, "like"));
        swipes.swipe(a, new SwipeRequest(c, "pass"));
        mvc.perform(get("/api/v1/recommendations").header("Authorization", auth(a)))
                .andExpect(status().isOk()).andExpect(jsonPath("$.items").isEmpty());
    }

    @Test
    void recommendationsListLikersFirstOldestLikeFirst() throws Exception {
        Long d = user("d");
        swipes.swipe(d, new SwipeRequest(a, "like"));
        swipes.swipe(c, new SwipeRequest(a, "like"));
        swipes.swipe(b, new SwipeRequest(a, "pass"));
        mvc.perform(get("/api/v1/recommendations").header("Authorization", auth(a)))
                .andExpect(status().isOk()).andExpect(jsonPath("$.items.length()").value(3))
                .andExpect(jsonPath("$.items[0].id").value(d.intValue()))
                .andExpect(jsonPath("$.items[1].id").value(c.intValue()))
                .andExpect(jsonPath("$.items[2].id").value(b.intValue()));
        swipes.swipe(a, new SwipeRequest(d, "pass"));
        mvc.perform(get("/api/v1/recommendations?limit=1").header("Authorization", auth(a)))
                .andExpect(jsonPath("$.items.length()").value(1))
                .andExpect(jsonPath("$.items[0].id").value(c.intValue()));
    }

    @Test
    void likeIsMarkedSwipedBackWhicheverSwipeComesFirst() throws Exception {
        Long d = user("d");
        swipes.swipe(b, new SwipeRequest(a, "like"));
        swipes.swipe(a, new SwipeRequest(b, "pass"));
        swipes.swipe(a, new SwipeRequest(c, "pass"));
        swipes.swipe(c, new SwipeRequest(a, "like"));
        swipes.swipe(d, new SwipeRequest(a, "like"));
        assertThat(jdbc.queryForList("select swiper_id from swipes where target_id = ? and action = 'LIKE' and swiped_back",
                Long.class, a)).containsExactlyInAnyOrder(b, c);
        mvc.perform(get("/api/v1/recommendations").header("Authorization", auth(a)))
                .andExpect(jsonPath("$.items.length()").value(1))
                .andExpect(jsonPath("$.items[0].id").value(d.intValue()));
    }

    @Test
    void recommendationsPageByCursorAndKeepLikers() throws Exception {
        Long d = user("d");
        mvc.perform(get("/api/v1/recommendations?limit=2").header("Authorization", auth(a)))
                .andExpect(jsonPath("$.items[0].id").value(b.intValue()))
                .andExpect(jsonPath("$.items[1].id").value(c.intValue()))
                .andExpect(jsonPath("$.next_after").value(c.intValue()));
        // served but not swiped: b and c are skipped from this cursor on; a liker shows whatever its id
        swipes.swipe(b, new SwipeRequest(a, "like"));
        mvc.perform(get("/api/v1/recommendations?limit=2&after=" + c).header("Authorization", auth(a)))
                .andExpect(jsonPath("$.items.length()").value(2))
                .andExpect(jsonPath("$.items[0].id").value(b.intValue()))
                .andExpect(jsonPath("$.items[1].id").value(d.intValue()))
                .andExpect(jsonPath("$.next_after").value(d.intValue()));
        // exhausted: empty page, cursor unchanged; after=0 starts over
        swipes.swipe(a, new SwipeRequest(b, "pass"));
        mvc.perform(get("/api/v1/recommendations?after=" + d).header("Authorization", auth(a)))
                .andExpect(jsonPath("$.items").isEmpty())
                .andExpect(jsonPath("$.next_after").value(d.intValue()));
        mvc.perform(get("/api/v1/recommendations").header("Authorization", auth(a)))
                .andExpect(jsonPath("$.items[0].id").value(c.intValue()));
    }

    @Test
    void recommendationsEnforceDefaultAndLimit() throws Exception {
        for (int i = 0; i < 55; i++) user("extra" + i);
        mvc.perform(get("/api/v1/recommendations").header("Authorization", auth(a)))
                .andExpect(jsonPath("$.items.length()").value(20));
        mvc.perform(get("/api/v1/recommendations?limit=50").header("Authorization", auth(a)))
                .andExpect(jsonPath("$.items.length()").value(50));
        for (String limit : new String[]{"0", "-1", "51", "abc"}) {
            mvc.perform(get("/api/v1/recommendations?limit=" + limit).header("Authorization", auth(a)))
                    .andExpect(status().isBadRequest()).andExpect(jsonPath("$.error.code").exists());
        }
    }

    @Test
    void bothEndpointsRequireAuthentication() throws Exception {
        mvc.perform(get("/api/v1/recommendations")).andExpect(status().isUnauthorized());
        mvc.perform(post("/api/v1/swipes").contentType(MediaType.APPLICATION_JSON)
                .content("{\"target_id\":" + b + ",\"action\":\"like\"}"))
                .andExpect(status().isUnauthorized());
        mvc.perform(get("/api/v1/recommendations").header("Authorization", "Bearer invalid"))
                .andExpect(status().isUnauthorized());
    }

    @Test
    void validatesRequestAndBusinessErrors() throws Exception {
        for (String body : new String[]{"{}", "null", "{", "{\"target_id\":0,\"action\":\"like\"}",
                "{\"target_id\":" + b + ",\"action\":\"LIKE\"}",
                "{\"target_id\":" + b + ",\"action\":\"undo\"}",
                "{\"target_id\":" + a + ",\"action\":\"like\"}"}) {
            mvc.perform(post("/api/v1/swipes").header("Authorization", auth(a))
                    .contentType(MediaType.APPLICATION_JSON).content(body))
                    .andExpect(status().isBadRequest()).andExpect(jsonPath("$.error.code").exists());
        }
        mvc.perform(post("/api/v1/swipes").header("Authorization", auth(a))
                .contentType(MediaType.APPLICATION_JSON)
                .content("{\"target_id\":9223372036854775807,\"action\":\"like\"}"))
                .andExpect(status().isNotFound());
        assertThat(count("swipes")).isZero();
    }

    @Test
    void likeCreatesOneCanonicalMatchAndCancelDoesNotAllowReswipe() throws Exception {
        mvc.perform(post("/api/v1/swipes").header("Authorization", auth(b))
                .contentType(MediaType.APPLICATION_JSON)
                .content("{\"target_id\":" + a + ",\"action\":\"like\"}"))
                .andExpect(status().isCreated()).andExpect(jsonPath("$.swipe_id").isNumber())
                .andExpect(jsonPath("$.matched").value(false)).andExpect(content().string(org.hamcrest.Matchers.containsString("\"match\":null")));
        mvc.perform(post("/api/v1/swipes").header("Authorization", auth(a))
                .contentType(MediaType.APPLICATION_JSON)
                .content("{\"target_id\":" + b + ",\"action\":\"like\"}"))
                .andExpect(status().isCreated()).andExpect(jsonPath("$.matched").value(true))
                .andExpect(jsonPath("$.match.with_user_id").value(b.intValue()));
        assertThat(count("matches")).isEqualTo(1);
        assertThat(count("notifications")).isEqualTo(2);
        assertThat(jdbc.queryForObject("select user_a_id from matches", Long.class)).isEqualTo(a);
        Long matchId = jdbc.queryForObject("select id from matches", Long.class);
        mvc.perform(delete("/api/v1/matches/" + matchId).header("Authorization", auth(a)))
                .andExpect(status().isNoContent());
        mvc.perform(post("/api/v1/swipes").header("Authorization", auth(a))
                .contentType(MediaType.APPLICATION_JSON)
                .content("{\"target_id\":" + b + ",\"action\":\"pass\"}"))
                .andExpect(status().isConflict()).andExpect(jsonPath("$.error.code").value("ALREADY_SWIPED"));
        assertThat(count("swipes")).isEqualTo(2);
        assertThat(jdbc.queryForObject("select status from matches", String.class)).isEqualTo("CANCELLED");
    }

    @Test
    void passDoesNotMatchIncomingLike() {
        swipes.swipe(a, new SwipeRequest(b, "like"));
        assertThat(swipes.swipe(b, new SwipeRequest(a, "pass")).matched()).isFalse();
        assertThat(count("matches")).isZero();
        assertThat(count("notifications")).isZero();
    }

    @Test
    void concurrentReciprocalLikesCreateExactlyOneMatch() throws Exception {
        var gate = new CyclicBarrier(2);
        try (var pool = Executors.newFixedThreadPool(2)) {
            var first = pool.submit(() -> { gate.await(5, TimeUnit.SECONDS); return swipes.swipe(a, new SwipeRequest(b, "like")); });
            var second = pool.submit(() -> { gate.await(5, TimeUnit.SECONDS); return swipes.swipe(b, new SwipeRequest(a, "like")); });
            SwipeResponse x = first.get(15, TimeUnit.SECONDS);
            SwipeResponse y = second.get(15, TimeUnit.SECONDS);
            assertThat(x.matched() ^ y.matched()).isTrue();
        }
        assertThat(count("swipes")).isEqualTo(2);
        assertThat(count("matches")).isEqualTo(1);
        assertThat(count("notifications")).isEqualTo(2);
        assertThat(jdbc.queryForObject("select low_likes and high_likes from pair_likes", Boolean.class)).isTrue();
    }

    @Test
    void manyConcurrentReciprocalLikesNeverLoseOrDuplicateMatches() throws Exception {
        var others = java.util.stream.IntStream.range(0, 20).mapToObj(i -> user("p" + i)).toList();
        var gate = new CyclicBarrier(others.size() * 2);
        try (var pool = Executors.newFixedThreadPool(others.size() * 2)) {
            var results = new java.util.ArrayList<java.util.concurrent.Future<SwipeResponse>>();
            for (Long other : others) {
                results.add(pool.submit(() -> { gate.await(5, TimeUnit.SECONDS); return swipes.swipe(a, new SwipeRequest(other, "like")); }));
                results.add(pool.submit(() -> { gate.await(5, TimeUnit.SECONDS); return swipes.swipe(other, new SwipeRequest(a, "like")); }));
            }
            long matched = 0;
            for (var r : results) matched += r.get(30, TimeUnit.SECONDS).matched() ? 1 : 0;
            assertThat(matched).isEqualTo(others.size());
        }
        assertThat(count("matches")).isEqualTo(others.size());
        assertThat(count("notifications")).isEqualTo(2L * others.size());
    }

    @Test
    void concurrentDuplicateSwipesReturnCreatedAndConflict() throws Exception {
        var gate = new CyclicBarrier(2);
        java.util.concurrent.Callable<Integer> call = () -> {
            gate.await(5, TimeUnit.SECONDS);
            try { swipes.swipe(a, new SwipeRequest(b, "like")); return 201; }
            catch (ApiException e) { return e.getStatus().value(); }
        };
        try (var pool = Executors.newFixedThreadPool(2)) {
            var first = pool.submit(call);
            var second = pool.submit(call);
            assertThat(java.util.List.of(first.get(15, TimeUnit.SECONDS), second.get(15, TimeUnit.SECONDS)))
                    .containsExactlyInAnyOrder(201, 409);
        }
        assertThat(count("swipes")).isEqualTo(1);
    }

    @Test
    void failedMatchInsertRollsBackNewSwipe() {
        swipes.swipe(b, new SwipeRequest(a, "like"));
        jdbc.execute("alter table matches add constraint test_reject_match check (id < 0)");
        try {
            assertThatThrownBy(() -> swipes.swipe(a, new SwipeRequest(b, "like")))
                    .isInstanceOf(org.springframework.dao.DataIntegrityViolationException.class);
            assertThat(count("swipes")).isEqualTo(1);
            assertThat(count("matches")).isZero();
            assertThat(count("notifications")).isZero();
            assertThat(jdbc.queryForObject("select count(*) from pair_likes where low_likes and high_likes", Long.class)).isZero();
        } finally {
            jdbc.execute("alter table matches drop constraint test_reject_match");
        }
    }

    @Test
    void failedNotificationInsertRollsBackMatchAndNewSwipe() {
        swipes.swipe(b, new SwipeRequest(a, "like"));
        jdbc.execute("alter table notifications add constraint test_reject_notification check (id < 0)");
        try {
            assertThatThrownBy(() -> swipes.swipe(a, new SwipeRequest(b, "like")))
                    .isInstanceOf(org.springframework.dao.DataIntegrityViolationException.class);
            assertThat(count("swipes")).isEqualTo(1);
            assertThat(count("matches")).isZero();
            assertThat(count("notifications")).isZero();
            assertThat(jdbc.queryForObject("select count(*) from pair_likes where low_likes and high_likes", Long.class)).isZero();
        } finally {
            jdbc.execute("alter table notifications drop constraint test_reject_notification");
        }
    }

    private long count(String table) {
        return jdbc.queryForObject("select count(*) from " + table, Long.class);
    }
}
