package com.cnf166.heartlink.benchagent;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class Issue9SseSendAdviceTest {
    @TempDir Path temp;

    @Test
    void correlatesMatchEventIdAndRecordsSendOutcome() throws Exception {
        Field output = Issue9AgentSink.class.getDeclaredField("sseOutput");
        output.setAccessible(true);
        output.set(null, temp.resolve("emits.jsonl"));
        var event = SseEmitter.event().id("481").name("match.created")
                .data(Map.of("notification_id", 481, "match_id", 12));

        String id = Issue9Agent.SseSendAdvice.beforeSend(event);
        assertEquals("481", id);
        Issue9Agent.SseSendAdvice.afterSend(id, null);
        Issue9Agent.SseSendAdvice.afterSend("482", new IOException("client disconnected"));

        String outputText = Files.readString(temp.resolve("emits.jsonl"));
        assertTrue(outputText.contains("\"notification_id\":\"481\""));
        assertTrue(outputText.contains("\"success\":true"));
        assertTrue(outputText.contains("\"notification_id\":\"482\""));
        assertTrue(outputText.contains("\"success\":false"));
    }

    @Test
    void correlatesTypedApplicationPayload() {
        var event = SseEmitter.event().id("483").name("match.created")
                .data(new MatchEvent(483L, 13L));

        assertEquals("483", Issue9Agent.SseSendAdvice.beforeSend(event));
    }

    private record MatchEvent(Long notificationId, Long matchId) { }
}
