package com.example.heartlink.entity;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import org.hibernate.annotations.ColumnDefault;

import java.io.Serializable;

/**
 * Entity: pair_likes
 * <p>
 * One row per unordered user pair (user_low_id &lt; user_high_id) recording which side has liked the other.
 * Written only by the upserts in {@link com.example.heartlink.repository.PairLikeRepository}.
 */
@Entity
@Table(name = "pair_likes",
        check = @CheckConstraint(name = "ck_pair_likes_order", constraint = "user_low_id < user_high_id"))
@IdClass(PairLike.Key.class)
@Getter
@NoArgsConstructor
public class PairLike {

    @Id
    @ManyToOne(fetch = FetchType.LAZY, optional = false)
    @JoinColumn(name = "user_low_id", nullable = false)
    private User userLow;

    @Id
    @ManyToOne(fetch = FetchType.LAZY, optional = false)
    @JoinColumn(name = "user_high_id", nullable = false)
    private User userHigh;

    @ColumnDefault("false")
    @Column(name = "low_likes", nullable = false)
    private boolean lowLikes;

    @ColumnDefault("false")
    @Column(name = "high_likes", nullable = false)
    private boolean highLikes;

    @NoArgsConstructor
    @AllArgsConstructor
    @EqualsAndHashCode
    public static class Key implements Serializable {
        private Long userLow;
        private Long userHigh;
    }
}
