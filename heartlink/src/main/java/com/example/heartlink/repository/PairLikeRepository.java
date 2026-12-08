package com.example.heartlink.repository;

import com.example.heartlink.entity.PairLike;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.Optional;

public interface PairLikeRepository extends JpaRepository<PairLike, PairLike.Key> {

    /** Records the low-ID user's like; returns whether the pair is now mutual, or empty if it was already recorded. */
    @Query(value = """
            INSERT INTO pair_likes (user_low_id, user_high_id, low_likes)
            VALUES (:low, :high, true)
            ON CONFLICT (user_low_id, user_high_id)
            DO UPDATE SET low_likes = true
            WHERE NOT pair_likes.low_likes
            RETURNING low_likes AND high_likes
            """, nativeQuery = true)
    Optional<Boolean> likeAsLow(@Param("low") Long low, @Param("high") Long high);

    /** Records the high-ID user's like; returns whether the pair is now mutual, or empty if it was already recorded. */
    @Query(value = """
            INSERT INTO pair_likes (user_low_id, user_high_id, high_likes)
            VALUES (:low, :high, true)
            ON CONFLICT (user_low_id, user_high_id)
            DO UPDATE SET high_likes = true
            WHERE NOT pair_likes.high_likes
            RETURNING low_likes AND high_likes
            """, nativeQuery = true)
    Optional<Boolean> likeAsHigh(@Param("low") Long low, @Param("high") Long high);
}
