package com.example.heartlink.recommendation.dto;

import com.example.heartlink.entity.User;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.List;

/** A page of profiles and the cursor to send as {@code after} for the next page. */
public record RecommendationResponse(List<Profile> items, @JsonProperty("next_after") long nextAfter) {
    public record Profile(Long id, String name, String bio) {
        public static Profile from(User user) {
            return new Profile(user.getId(), user.getName(), user.getBio());
        }
    }
}
