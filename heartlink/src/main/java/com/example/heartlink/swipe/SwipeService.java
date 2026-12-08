package com.example.heartlink.swipe;

import com.example.heartlink.common.error.ApiException;
import com.example.heartlink.entity.Match;
import com.example.heartlink.entity.SwipeAction;
import com.example.heartlink.match.MatchService;
import com.example.heartlink.repository.SwipeRepository;
import com.example.heartlink.repository.UserRepository;
import com.example.heartlink.swipe.dto.SwipeRequest;
import com.example.heartlink.swipe.dto.SwipeResponse;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

@Service
public class SwipeService {
    private final UserRepository users;
    private final SwipeRepository swipes;
    private final MatchService matches;

    public SwipeService(UserRepository users, SwipeRepository swipes, MatchService matches) {
        this.users = users;
        this.swipes = swipes;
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

        SwipeAction action = "like".equals(request.action()) ? SwipeAction.LIKE : SwipeAction.PASS;
        var outcome = swipes.record(userId, targetId, action.name());
        if (!outcome.getSwiperExists()) {
            throw new ApiException(HttpStatus.UNAUTHORIZED, "USER_NOT_FOUND", "User does not exist");
        }
        if (!outcome.getTargetExists()) {
            throw new ApiException(HttpStatus.NOT_FOUND, "TARGET_NOT_FOUND", "Target user does not exist");
        }
        if (outcome.getSwipeId() == null) {
            throw new ApiException(HttpStatus.CONFLICT, "ALREADY_SWIPED", "You have already swiped this user");
        }

        SwipeResponse.MatchInfo matchInfo = null;
        if (outcome.getMutual()) {
            Match match = matches.createForMutualLike(users.getReferenceById(userId), users.getReferenceById(targetId));
            matchInfo = new SwipeResponse.MatchInfo(match.getId(), targetId);
        }
        return new SwipeResponse(outcome.getSwipeId(), matchInfo != null, matchInfo);
    }
}
