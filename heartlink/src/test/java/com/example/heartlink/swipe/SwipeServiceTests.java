package com.example.heartlink.swipe;

import com.example.heartlink.common.error.ApiException;
import com.example.heartlink.entity.Match;
import com.example.heartlink.entity.User;
import com.example.heartlink.match.MatchService;
import com.example.heartlink.repository.SwipeRepository;
import com.example.heartlink.repository.UserRepository;
import com.example.heartlink.swipe.dto.SwipeRequest;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.mockito.ArgumentMatchers.any;

class SwipeServiceTests {
    final UserRepository users = mock(UserRepository.class);
    final SwipeRepository swipes = mock(SwipeRepository.class);
    final MatchService matches = mock(MatchService.class);
    final SwipeService service = new SwipeService(users, swipes, matches);

    record Outcome(boolean getSwiperExists, boolean getTargetExists, Long getSwipeId, boolean getMutual)
            implements SwipeRepository.Outcome {}

    void givenOutcome(long swiper, long target, String action, Outcome outcome) {
        when(swipes.record(swiper, target, action)).thenReturn(outcome);
        for (long id : new long[] {swiper, target}) {
            when(users.getReferenceById(id)).thenReturn(User.builder().id(id).build());
        }
    }

    @Test
    void selfSwipeAndInvalidActionDoNotWrite() {
        assertThatThrownBy(() -> service.swipe(1L, new SwipeRequest(1L, "like")))
                .isInstanceOfSatisfying(ApiException.class, e -> assertThat(e.getCode()).isEqualTo("SELF_SWIPE"));
        assertThatThrownBy(() -> service.swipe(1L, new SwipeRequest(2L, "undo")))
                .isInstanceOf(ApiException.class);
        verifyNoInteractions(users, swipes, matches);
    }

    @Test
    void missingTargetAndDeletedCallerHaveDifferentErrors() {
        givenOutcome(2L, 1L, "LIKE", new Outcome(true, false, null, false));
        assertThatThrownBy(() -> service.swipe(2L, new SwipeRequest(1L, "like")))
                .isInstanceOfSatisfying(ApiException.class, e -> assertThat(e.getStatus().value()).isEqualTo(404));
        givenOutcome(1L, 2L, "LIKE", new Outcome(false, true, null, false));
        assertThatThrownBy(() -> service.swipe(1L, new SwipeRequest(2L, "like")))
                .isInstanceOfSatisfying(ApiException.class, e -> assertThat(e.getStatus().value()).isEqualTo(401));
        verifyNoInteractions(matches);
    }

    @Test
    void duplicateSwipeIsConflict() {
        givenOutcome(1L, 2L, "PASS", new Outcome(true, true, null, false));
        assertThatThrownBy(() -> service.swipe(1L, new SwipeRequest(2L, "pass")))
                .isInstanceOfSatisfying(ApiException.class, e -> assertThat(e.getCode()).isEqualTo("ALREADY_SWIPED"));
        verifyNoInteractions(matches);
    }

    @Test
    void passAndOneSidedLikeDoNotMatch() {
        givenOutcome(1L, 2L, "PASS", new Outcome(true, true, 10L, false));
        var result = service.swipe(1L, new SwipeRequest(2L, "pass"));
        assertThat(result.swipeId()).isEqualTo(10L);
        assertThat(result.matched()).isFalse();
        assertThat(result.match()).isNull();
        givenOutcome(1L, 3L, "LIKE", new Outcome(true, true, 11L, false));
        assertThat(service.swipe(1L, new SwipeRequest(3L, "like")).matched()).isFalse();
        verifyNoInteractions(matches);
    }

    @Test
    void mutualLikeCreatesMatch() {
        givenOutcome(2L, 1L, "LIKE", new Outcome(true, true, 10L, true));
        when(matches.createForMutualLike(any(), any())).thenAnswer(i ->
                Match.builder().id(20L).userA(i.getArgument(0)).userB(i.getArgument(1)).build());
        var result = service.swipe(2L, new SwipeRequest(1L, "like"));
        assertThat(result.match().id()).isEqualTo(20L);
        assertThat(result.match().withUserId()).isEqualTo(1L);
    }
}
