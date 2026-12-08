package com.example.heartlink.swipe;

import com.example.heartlink.common.error.ApiException;
import com.example.heartlink.entity.Match;
import com.example.heartlink.entity.Swipe;
import com.example.heartlink.entity.SwipeAction;
import com.example.heartlink.entity.User;
import com.example.heartlink.match.MatchService;
import com.example.heartlink.repository.PairLikeRepository;
import com.example.heartlink.repository.SwipeRepository;
import com.example.heartlink.repository.UserRepository;
import com.example.heartlink.swipe.dto.SwipeRequest;
import com.example.heartlink.swipe.dto.SwipeResponse;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

@Service
public class SwipeService {
    private final UserRepository users;
    private final SwipeRepository swipes;
    private final PairLikeRepository pairLikes;
    private final MatchService matches;

    public SwipeService(UserRepository users, SwipeRepository swipes, PairLikeRepository pairLikes,
                        MatchService matches) {
        this.users = users;
        this.swipes = swipes;
        this.pairLikes = pairLikes;
        this.matches = matches;
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    public SwipeResponse swipe(Long userId, SwipeRequest request) {
        Long targetId = request.targetId();
        if (targetId == null || targetId <= 0
                || !("like".equals(request.action()) || "pass".equals(request.action()))) {
            throw new ApiException(HttpStatus.BAD_REQUEST, "VALIDATION_ERROR", "Invalid target_id or action");
        }
        if (userId.equals(targetId)) {
            throw new ApiException(HttpStatus.BAD_REQUEST, "SELF_SWIPE", "Cannot swipe yourself");
        }
        if (!users.existsById(userId)) {
            throw new ApiException(HttpStatus.UNAUTHORIZED, "USER_NOT_FOUND", "User does not exist");
        }
        if (!users.existsById(targetId)) {
            throw new ApiException(HttpStatus.NOT_FOUND, "TARGET_NOT_FOUND", "Target user does not exist");
        }
        if (swipes.existsBySwiperIdAndTargetId(userId, targetId)) {
            throw alreadySwiped();
        }

        User swiper = users.getReferenceById(userId);
        User target = users.getReferenceById(targetId);
        SwipeAction action = "like".equals(request.action()) ? SwipeAction.LIKE : SwipeAction.PASS;
        Swipe swipe;
        try {
            swipe = swipes.saveAndFlush(Swipe.builder().swiper(swiper).target(target).action(action).build());
        } catch (DataIntegrityViolationException e) {
            // A concurrent identical swipe committed first; uq_swipe_pair rejected this one.
            throw alreadySwiped();
        }

        SwipeResponse.MatchInfo matchInfo = null;
        if (action == SwipeAction.LIKE && recordLike(userId, targetId)) {
            Match match = matches.createForMutualLike(swiper, target);
            matchInfo = new SwipeResponse.MatchInfo(match.getId(), targetId);
        }
        return new SwipeResponse(swipe.getId(), matchInfo != null, matchInfo);
    }

    /** Records the like on the pair row; true only for the like that makes the pair mutual. */
    private boolean recordLike(Long userId, Long targetId) {
        // The upsert waits only on a concurrent like of the same pair, so exactly one of two racing likes sees both flags.
        var mutual = userId < targetId
                ? pairLikes.likeAsLow(userId, targetId)
                : pairLikes.likeAsHigh(targetId, userId);
        return mutual.orElse(false);
    }

    private static ApiException alreadySwiped() {
        return new ApiException(HttpStatus.CONFLICT, "ALREADY_SWIPED", "You have already swiped this user");
    }
}
