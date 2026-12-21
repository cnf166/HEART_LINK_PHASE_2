package com.example.heartlink.recommendation;

import com.example.heartlink.common.error.ApiException;
import com.example.heartlink.entity.User;
import com.example.heartlink.recommendation.dto.RecommendationResponse;
import com.example.heartlink.repository.UserRepository;
import org.springframework.data.domain.PageRequest;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.LinkedHashMap;

@Service
public class RecommendationService {
    private final UserRepository userRepository;

    public RecommendationService(UserRepository userRepository) {
        this.userRepository = userRepository;
    }

    @Transactional(readOnly = true)
    public RecommendationResponse list(Long userId, int limit, long after) {
        if (limit < 1 || limit > 50) {
            throw new ApiException(HttpStatus.BAD_REQUEST, "INVALID_LIMIT", "limit must be between 1 and 50");
        }
        if (!userRepository.existsById(userId)) {
            throw new ApiException(HttpStatus.UNAUTHORIZED, "USER_NOT_FOUND", "User does not exist");
        }
        // users who already liked the caller first, then the rest by id after the cursor; an unswiped liker is in both lists
        var picked = new LinkedHashMap<Long, User>();
        userRepository.findLikers(userId, PageRequest.of(0, limit)).forEach(u -> picked.put(u.getId(), u));
        long nextAfter = after;
        if (picked.size() < limit) {
            for (User u : userRepository.findRecommendations(userId, after, PageRequest.of(0, limit))) {
                if (picked.size() == limit) break;
                picked.putIfAbsent(u.getId(), u);
                // likers have any id, so only the id-ordered list moves the cursor
                nextAfter = u.getId();
            }
        }
        var profiles = picked.values().stream().map(RecommendationResponse.Profile::from).toList();
        return new RecommendationResponse(profiles, nextAfter);
    }
}
