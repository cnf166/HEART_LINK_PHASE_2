package com.example.heartlink.chat;

import com.example.heartlink.chat.delivery.ChatMessageCommitted;
import com.example.heartlink.chat.dto.*;
import com.example.heartlink.chat.experimental.ExperimentalMessagePageResponse;
import com.example.heartlink.chat.experimental.MessageCreated;
import com.example.heartlink.common.error.ApiException;
import com.example.heartlink.entity.*;
import com.example.heartlink.repository.*;
import org.springframework.context.ApplicationEventPublisher;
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
    private final ApplicationEventPublisher events;
    private final Clock clock;

    public ChatService(MatchRepository matches, MessageRepository messages, UserRepository users,
                       ChatIdempotencyKeyRepository keys, ApplicationEventPublisher events, Clock clock) {
        this.matches = matches;
        this.messages = messages;
        this.users = users;
        this.keys = keys;
        this.events = events;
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
        Long recipientId = match.getUserA().getId().equals(userId)
                ? match.getUserB().getId() : match.getUserA().getId();
        // PostgreSQL keeps microseconds; truncating makes this response equal to a later replay or history read.
        var message = messages.saveAndFlush(Message.builder().match(match).sender(sender)
                .content(request.content()).createdAt(clock.instant().truncatedTo(ChronoUnit.MICROS)).build());
        keys.attach(userId, request.idempotencyKey(), message.getId());
        events.publishEvent(new ChatMessageCommitted(matchId, message.getId(), userId, recipientId));
        events.publishEvent(new MessageCreated(matchId, message.getId(), recipientId));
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
        return list(userId, matchId, limit, before, null);
    }

    /**
     * Pure PostgreSQL read supporting both backward history pagination ({@code before}, descending IDs)
     * and forward catch-up ({@code after}, ascending IDs).
     */
    @Transactional(readOnly = true)
    public MessagePageResponse list(Long userId, Long matchId, int limit, Long before, Long after) {
        if (before != null && after != null) {
            throw new ApiException(HttpStatus.BAD_REQUEST, "VALIDATION_ERROR",
                    "Cannot specify both before and after cursors");
        }
        if (limit < 1 || limit > 50 || (before != null && before < 1) || (after != null && after < 0)) {
            throw new ApiException(HttpStatus.BAD_REQUEST, "VALIDATION_ERROR", "Invalid limit or cursor");
        }
        requireUser(userId);
        requireParticipant(matches.findById(matchId).orElseThrow(this::notFound), userId);
        if (after != null) {
            var rows = messages.findByMatchIdAndIdGreaterThanOrderByIdAsc(matchId, after, PageRequest.of(0, limit + 1));
            var items = rows.stream().limit(limit).map(MessageResponse::from).toList();
            Long nextAfter = rows.size() > limit ? items.getLast().id() : null;
            return new MessagePageResponse(items, null, nextAfter);
        }
        return listBackwardPage(matchId, limit, before);
    }

    /**
     * Delegates experimental Issue #11 cursor endpoint to the unified PostgreSQL read path.
     */
    @Transactional(readOnly = true)
    public ExperimentalMessagePageResponse listExperimental(Long userId, Long matchId, int limit,
                                                            Long before, Long after) {
        MessagePageResponse page = list(userId, matchId, limit, before, after);
        return new ExperimentalMessagePageResponse(page.items(), page.nextBefore(), page.nextAfter());
    }

    private MessagePageResponse listBackwardPage(Long matchId, int limit, Long before) {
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

    @Transactional(readOnly = true)
    public void requireActiveUser(Long userId) {
        requireUser(userId);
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
