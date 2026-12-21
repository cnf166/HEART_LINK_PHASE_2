package com.example.heartlink.chat.delivery;

import com.example.heartlink.chat.ChatService;
import com.example.heartlink.common.error.ApiError;
import com.example.heartlink.common.security.CurrentUser;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import io.swagger.v3.oas.annotations.security.SecurityRequirement;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;

/**
 * Production HTTP adapter for the per-Member Chat Hint Stream ({@code GET /api/v1/chat/stream}).
 * Remains mapped when SSE is disabled so clients deterministically receive {@code 503 CHAT_STREAM_DISABLED}
 * and fall back to PostgreSQL polling.
 */
@RestController
@RequestMapping("/api/v1/chat")
@SecurityRequirement(name = "bearerAuth")
public class ChatStreamController {

    private static final JsonMapper JSON = JsonMapper.builder().build();
    private static final long OVERLOAD_RETRY_AFTER_SECONDS = 5L;

    private final ChatService chat;
    private final ChatDeliveryProperties properties;
    private final ObjectProvider<ChatStreamRegistry> registryProvider;

    public ChatStreamController(ChatService chat,
                                ChatDeliveryProperties properties,
                                ObjectProvider<ChatStreamRegistry> registryProvider) {
        this.chat = chat;
        this.properties = properties;
        this.registryProvider = registryProvider;
    }

    @GetMapping(value = "/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    @Operation(summary = "Live chat hint stream", description = "Authenticated non-blocking SSE stream. "
            + "Emits pure {match_id, message_id} hints after commit (event: message.created). "
            + "Clients retrieve durable messages via GET /api/v1/matches/{matchId}/messages?after=... "
            + "and fall back to polling on 503 CHAT_STREAM_DISABLED or 503 SERVICE_BUSY.")
    @ApiResponses({
            @ApiResponse(responseCode = "200", description = "SSE stream established"),
            @ApiResponse(responseCode = "401", description = "Missing/invalid token or user", content = @Content),
            @ApiResponse(responseCode = "503", description = "SSE disabled (CHAT_STREAM_DISABLED) or at capacity (SERVICE_BUSY)", content = @Content)
    })
    public void subscribe(
            @Parameter(hidden = true) @RequestAttribute(CurrentUser.ID) Long userId,
            @Parameter(hidden = true) @RequestAttribute(CurrentUser.EXPIRES_AT) Instant expiresAt,
            HttpServletRequest request,
            HttpServletResponse response) throws IOException {
        ChatStreamRegistry registry = registryProvider.getIfAvailable();
        if (!properties.sseEnabled() || registry == null) {
            writeUnavailable(response,
                    properties.sseDisabledRetryAfterSeconds(),
                    "CHAT_STREAM_DISABLED",
                    "Chat SSE stream is currently disabled. Fall back to message polling.");
            return;
        }
        chat.requireActiveUser(userId);
        try {
            registry.subscribe(userId, expiresAt,
                    () -> new ServletNonBlockingStreamChannel(request, response));
        } catch (ChatStreamCapacityException busy) {
            writeUnavailable(response,
                    OVERLOAD_RETRY_AFTER_SECONDS,
                    "SERVICE_BUSY",
                    "Chat SSE capacity reached. Retry after 5 seconds or fall back to polling.");
        }
    }

    static void writeUnavailable(HttpServletResponse response,
                                 long retryAfterSeconds,
                                 String code,
                                 String message) throws IOException {
        response.setStatus(HttpStatus.SERVICE_UNAVAILABLE.value());
        response.setHeader(HttpHeaders.RETRY_AFTER, Long.toString(retryAfterSeconds));
        response.setContentType(MediaType.APPLICATION_JSON_VALUE);
        response.setCharacterEncoding(StandardCharsets.UTF_8.name());
        response.getWriter().write(JSON.writeValueAsString(ApiError.of(code, message)));
        response.getWriter().flush();
    }
}
