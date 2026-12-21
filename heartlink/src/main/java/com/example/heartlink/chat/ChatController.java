package com.example.heartlink.chat;

import com.example.heartlink.chat.dto.*;
import com.example.heartlink.common.ratelimit.RateLimitAction;
import com.example.heartlink.common.ratelimit.RateLimited;
import com.example.heartlink.common.security.CurrentUser;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.security.SecurityRequirement;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import org.springframework.http.HttpStatus;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.*;

@Validated
@RestController
@RequestMapping("/api/v1/matches/{matchId}/messages")
@SecurityRequirement(name = "bearerAuth")
public class ChatController {
    private final ChatService chat;

    public ChatController(ChatService chat) {
        this.chat = chat;
    }

    @PostMapping
    @RateLimited(RateLimitAction.SEND_MESSAGE)
    @ResponseStatus(HttpStatus.CREATED)
    @Operation(summary = "Send a text message", description = "Only participants of an active match can send messages. Content: 1-2000 characters.")
    public MessageResponse send(
            @Parameter(hidden = true) @RequestAttribute(CurrentUser.ID) Long userId,
            @PathVariable @Min(1) Long matchId,
            @Valid @RequestBody SendMessageRequest request) {
        return chat.send(userId, matchId, request);
    }

    @GetMapping
    @Operation(summary = "Message history", description = "Without after: newest ID first using before/next_before for older history. "
            + "With after (>= 0): ascending IDs newer than after using next_after for forward catch-up. "
            + "Cannot specify both before and after. Active match participants only.")
    public MessagePageResponse list(
            @Parameter(hidden = true) @RequestAttribute(CurrentUser.ID) Long userId,
            @PathVariable @Min(1) Long matchId,
            @RequestParam(defaultValue = "20") int limit,
            @RequestParam(required = false) Long before,
            @RequestParam(required = false) Long after) {
        return chat.list(userId, matchId, limit, before, after);
    }
}
