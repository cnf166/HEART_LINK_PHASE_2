package com.example.heartlink.chat.experimental;

import com.example.heartlink.chat.ChatService;
import com.example.heartlink.common.security.CurrentUser;
import io.swagger.v3.oas.annotations.Hidden;
import jakarta.validation.constraints.Min;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/** Experimental HTTP adapter for Issue #11 cursor polling and SSE catch-up. Disabled by default. */
@Hidden
@Validated
@RestController
@RequestMapping("/api/v1/experimental/matches/{matchId}/messages")
@ConditionalOnExpression(
        "'${app.chat-experiment.mode:disabled}'.equalsIgnoreCase('cursor')"
                + " or '${app.chat-experiment.mode:disabled}'.equalsIgnoreCase('sse')")
public class ChatExperimentController {

    private final ChatService chat;

    public ChatExperimentController(ChatService chat) {
        this.chat = chat;
    }

    @GetMapping
    public ExperimentalMessagePageResponse list(
            @RequestAttribute(CurrentUser.ID) Long userId,
            @PathVariable @Min(1) Long matchId,
            @RequestParam(defaultValue = "20") int limit,
            @RequestParam(required = false) Long before,
            @RequestParam(required = false) Long after) {
        return chat.listExperimental(userId, matchId, limit, before, after);
    }
}
