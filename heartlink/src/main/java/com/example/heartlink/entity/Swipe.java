package com.example.heartlink.entity;

import jakarta.persistence.*;
import lombok.*;
import org.hibernate.annotations.ColumnDefault;

import java.time.Instant;

/**
 * Entity: swipes
 * <p>
 * id (PK), swiper_id, target_id, action (like/pass), created_at
 */
@Entity
@Table(name = "swipes",
        uniqueConstraints = {
                @UniqueConstraint(name = "uq_swipe_pair", columnNames = {"swiper_id", "target_id"})
        },
        indexes = {
                // incoming swipes of a user, oldest first
                @Index(name = "ix_swipes_target", columnList = "target_id, created_at"),
                // likes the target has not swiped back, oldest first (recommendations: users who liked me)
                @Index(name = "ix_swipes_pending_likes", columnList = "target_id, created_at",
                        options = "where action = 'LIKE' and not swiped_back")
        })
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class Swipe {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @ManyToOne(fetch = FetchType.LAZY, optional = false)
    @JoinColumn(name = "swiper_id", nullable = false)
    private User swiper;

    @ManyToOne(fetch = FetchType.LAZY, optional = false)
    @JoinColumn(name = "target_id", nullable = false)
    private User target;

    @Enumerated(EnumType.STRING)
    @Column(name = "action", nullable = false, length = 10)
    private SwipeAction action;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    /** For a LIKE: whether the target has swiped the swiper. */
    @ColumnDefault("false")
    @Column(name = "swiped_back", nullable = false)
    private boolean swipedBack;

    @PrePersist
    protected void onCreate() {
        if (createdAt == null) {
            createdAt = Instant.now();
        }
    }
}
