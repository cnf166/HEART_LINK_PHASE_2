package com.example.heartlink.repository;

import com.example.heartlink.entity.User;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.data.domain.Pageable;

import java.util.List;
import java.util.Optional;

public interface UserRepository extends JpaRepository<User, Long> {
    Optional<User> findByEmail(String email);

    boolean existsByEmail(String email);

    /** Users with id above {@code after} whom {@code userId} has not swiped, by id. */
    @Query("""
            select u from User u
            where u.id > :after and u.id <> :userId
              and not exists (select s.id from Swipe s
                              where s.swiper.id = :userId and s.target.id = u.id)
            order by u.id
            """)
    List<User> findRecommendations(@Param("userId") Long userId, @Param("after") long after, Pageable pageable);

    /** Users who liked {@code userId} and whom {@code userId} has not swiped, oldest like first. */
    // swipedBack = false walks only unanswered likes (ix_swipes_pending_likes) instead of skipping answered ones on
    // every call; not exists still drops a like whose answer committed concurrently and left the flag unset
    @Query("""
            select s.swiper from Swipe s
            where s.target.id = :userId
              and s.action = com.example.heartlink.entity.SwipeAction.LIKE
              and s.swipedBack = false
              and not exists (select m.id from Swipe m
                              where m.swiper.id = :userId and m.target = s.swiper)
            order by s.createdAt, s.swiper.id
            """)
    List<User> findLikers(@Param("userId") Long userId, Pageable pageable);
}
