package com.example.heartlink.repository;

import com.example.heartlink.entity.Swipe;
import com.example.heartlink.entity.SwipeAction;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface SwipeRepository extends JpaRepository<Swipe, Long> {
    boolean existsBySwiperIdAndTargetIdAndAction(Long swiperId, Long targetId, SwipeAction action);

    /** Result of {@link #record}: swipeId is null when the swipe was not inserted. */
    interface Outcome {
        boolean getSwiperExists();

        boolean getTargetExists();

        Long getSwipeId();

        boolean getMutual();
    }

    /**
     * Inserts the swipe if both users exist and the pair was not swiped before, marks the target's like of the
     * swiper as swiped back, and for a LIKE records it on the pair_likes row; mutual is true only for the like that
     * makes the pair mutual.
     */
    // One round trip. The pair_likes upsert runs only if the swipe row was inserted, so a duplicate swipe never
    // touches it. Two racing likes of the same pair serialize on the pair_likes row; the second one's DO UPDATE
    // sees the first one's committed flag, so exactly one of them returns mutual = true.
    // swiped_back is set from both sides: on the new like if the target already swiped, and on the target's like
    // when answering it. A like and its answer committing at the same time can each miss the other and leave it
    // false; findLikers still checks the answering swipe, so that only costs one extra row there.
    @Query(value = """
            WITH chk AS (
                SELECT EXISTS (SELECT 1 FROM users WHERE id = :swiper) AS swiper_ok,
                       EXISTS (SELECT 1 FROM users WHERE id = :target) AS target_ok
            ), s AS (
                INSERT INTO swipes (swiper_id, target_id, action, created_at, swiped_back)
                SELECT :swiper, :target, :action, now(),
                       :action = 'LIKE' AND EXISTS (SELECT 1 FROM swipes WHERE swiper_id = :target AND target_id = :swiper)
                FROM chk WHERE swiper_ok AND target_ok
                ON CONFLICT (swiper_id, target_id) DO NOTHING
                RETURNING id
            ), b AS (
                UPDATE swipes SET swiped_back = true
                WHERE swiper_id = :target AND target_id = :swiper AND action = 'LIKE' AND EXISTS (SELECT 1 FROM s)
            ), p AS (
                INSERT INTO pair_likes (user_low_id, user_high_id, low_likes, high_likes)
                SELECT LEAST(:swiper, :target), GREATEST(:swiper, :target), :swiper < :target, :swiper > :target
                FROM s WHERE :action = 'LIKE'
                ON CONFLICT (user_low_id, user_high_id) DO UPDATE
                SET low_likes = pair_likes.low_likes OR EXCLUDED.low_likes,
                    high_likes = pair_likes.high_likes OR EXCLUDED.high_likes
                RETURNING low_likes AND high_likes AS mutual
            )
            SELECT chk.swiper_ok AS "swiperExists", chk.target_ok AS "targetExists",
                   (SELECT id FROM s) AS "swipeId", COALESCE((SELECT mutual FROM p), false) AS "mutual"
            FROM chk
            """, nativeQuery = true)
    Outcome record(@Param("swiper") Long swiperId, @Param("target") Long targetId, @Param("action") String action);
}
