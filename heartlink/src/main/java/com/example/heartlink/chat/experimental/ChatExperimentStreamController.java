package com.example.heartlink.chat.experimental;

import com.example.heartlink.chat.ChatService;
import com.example.heartlink.common.security.CurrentUser;
import io.swagger.v3.oas.annotations.Hidden;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.time.Instant;

/** Experimental per-member Chat Hint Stream HTTP adapter for Issue #11. Disabled unless mode=sse. */
@Hidden
@RestController
@RequestMapping("/api/v1/experimental/chat")
@ConditionalOnProperty(prefix = "app.chat-experiment", name = "mode", havingValue = "sse")
public class ChatExperimentStreamController {

    private final ChatService chat;
    private final ChatHintStream stream;

    public ChatExperimentStreamController(ChatService chat, ChatHintStream stream) {
        this.chat = chat;
        this.stream = stream;
    }

    @GetMapping(value = "/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public ResponseEntity<SseEmitter> subscribe(
            @RequestAttribute(CurrentUser.ID) Long userId,
            @RequestAttribute(CurrentUser.EXPIRES_AT) Instant expiresAt) {
        chat.requireActiveUser(userId);
        return ResponseEntity.ok()
                .contentType(MediaType.TEXT_EVENT_STREAM)
                .header("Cache-Control", "no-cache, no-transform")
                .header("X-Accel-Buffering", "no")
                .body(stream.subscribe(userId, expiresAt));
    }
}
