package com.example.heartlink.chat;

import com.example.heartlink.chat.dto.*;
import com.example.heartlink.common.error.ApiException;
import com.example.heartlink.entity.*;
import com.example.heartlink.repository.*;
import org.springframework.data.domain.PageRequest;
import org.springframework.http.HttpStatus;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import java.time.Clock;
import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.concurrent.TimeUnit;

@Service
public class ChatService {
    private final MatchRepository matches;
    private final MessageRepository messages;
    private final UserRepository users;
    private final ChatIdempotencyKeyRepository keys;
    private final Clock clock;

    public ChatService(MatchRepository matches, MessageRepository messages, UserRepository users,
                       ChatIdempotencyKeyRepository keys, Clock clock) {
        this.matches = matches;
        this.messages = messages;
        this.users = users;
        this.keys = keys;
        this.clock = clock;
    }

    @Transactional
    public MessageResponse send(Long userId, Long matchId, SendMessageRequest request) {
        if (request == null || request.content() == null || request.content().isBlank()
                || request.content().length() > 2000 || request.idempotencyKey() == null) {
            throw new ApiException(HttpStatus.BAD_REQUEST, "VALIDATION_ERROR",
                    "Content must contain 1-2000 characters and idempotency_key is required");
        }
        requireUser(userId);
        var match = matches.findByIdForMessage(matchId).orElseThrow(this::notFound);
        requireParticipant(match, userId);
        // A key that already exists means this is a retry: replay the message it created instead of sending again.
        if (keys.claim(userId, request.idempotencyKey(), clock.instant()) == 0) {
            return replay(userId, matchId, request);
        }
        var sender = match.getUserA().getId().equals(userId) ? match.getUserA() : match.getUserB();
        // PostgreSQL keeps microseconds; truncating makes this response equal to a later replay or history read.
        var message = messages.saveAndFlush(Message.builder().match(match).sender(sender)
                .content(request.content()).createdAt(clock.instant().truncatedTo(ChronoUnit.MICROS)).build());
        keys.attach(userId, request.idempotencyKey(), message.getId());
        return MessageResponse.from(message);
    }

    /** Deletes chat idempotency keys older than 24 hours. */
    @Scheduled(fixedDelay = 1, timeUnit = TimeUnit.HOURS)
    @Transactional
    public void deleteExpiredKeys() {
        keys.deleteCreatedBefore(clock.instant().minus(Duration.ofHours(24)));
    }

    @Transactional(readOnly = true)
    public MessagePageResponse list(Long userId, Long matchId, int limit, Long before) {
        if (limit < 1 || limit > 50 || (before != null && before < 1)) {
            throw new ApiException(HttpStatus.BAD_REQUEST, "VALIDATION_ERROR", "Invalid limit or before cursor");
        }
        requireUser(userId);
        requireParticipant(matches.findById(matchId).orElseThrow(this::notFound), userId);
        // Fetch one extra row to determine whether older messages remain without a count query.
        var page = PageRequest.of(0, limit + 1);
        var rows = before == null ? messages.findByMatchIdOrderByIdDesc(matchId, page)
                : messages.findByMatchIdAndIdLessThanOrderByIdDesc(matchId, before, page);
        var items = rows.stream().limit(limit).map(MessageResponse::from).toList();
        Long nextBefore = rows.size() > limit ? items.getLast().id() : null;
        return new MessagePageResponse(items, nextBefore);
    }

    private MessageResponse replay(Long userId, Long matchId, SendMessageRequest request) {
        return keys.findMessageId(userId, request.idempotencyKey()).flatMap(messages::findById)
                .filter(m -> m.getMatch().getId().equals(matchId) && m.getContent().equals(request.content()))
                .map(MessageResponse::from)
                .orElseThrow(() -> new ApiException(HttpStatus.CONFLICT, "IDEMPOTENCY_KEY_CONFLICT",
                        "idempotency_key was already used for a different message"));
    }

    private void requireParticipant(Match match, Long userId) {
        if (!match.getUserA().getId().equals(userId) && !match.getUserB().getId().equals(userId)) {
            throw new ApiException(HttpStatus.FORBIDDEN, "MATCH_FORBIDDEN", "Only match participants can access messages");
        }
        if (match.getStatus() != MatchStatus.ACTIVE) {
            throw notFound();
        }
    }

    private void requireUser(Long userId) {
        if (!users.existsById(userId)) {
            throw new ApiException(HttpStatus.UNAUTHORIZED, "USER_NOT_FOUND", "User does not exist");
        }
    }

    private ApiException notFound() {
        return new ApiException(HttpStatus.NOT_FOUND, "MATCH_NOT_FOUND", "Active match was not found");
    }
}
