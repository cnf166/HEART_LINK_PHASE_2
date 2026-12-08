package com.example.heartlink.swipe;

import com.example.heartlink.common.error.ApiException;
import com.example.heartlink.entity.Match;
import com.example.heartlink.entity.Swipe;
import com.example.heartlink.entity.User;
import com.example.heartlink.match.MatchService;
import com.example.heartlink.repository.PairLikeRepository;
import com.example.heartlink.repository.SwipeRepository;
import com.example.heartlink.repository.UserRepository;
import com.example.heartlink.swipe.dto.SwipeRequest;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataIntegrityViolationException;
import java.util.Optional;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.mockito.ArgumentMatchers.any;

class SwipeServiceTests {
    final UserRepository users = mock(UserRepository.class);
    final SwipeRepository swipes = mock(SwipeRepository.class);
    final PairLikeRepository pairLikes = mock(PairLikeRepository.class);
    final MatchService matches = mock(MatchService.class);
    final SwipeService service = new SwipeService(users, swipes, pairLikes, matches);

    void givenUsers() {
        for (long id : new long[] {1L, 2L}) {
            when(users.existsById(id)).thenReturn(true);
            when(users.getReferenceById(id)).thenReturn(User.builder().id(id).build());
        }
        when(swipes.saveAndFlush(any())).thenAnswer(i -> {
            Swipe s = i.getArgument(0); s.setId(10L); return s;
        });
    }

    @Test
    void selfSwipeAndInvalidActionDoNotWrite() {
        assertThatThrownBy(() -> service.swipe(1L, new SwipeRequest(1L, "like")))
                .isInstanceOfSatisfying(ApiException.class, e -> assertThat(e.getCode()).isEqualTo("SELF_SWIPE"));
        assertThatThrownBy(() -> service.swipe(1L, new SwipeRequest(2L, "undo")))
                .isInstanceOf(ApiException.class);
        verifyNoInteractions(users, swipes, pairLikes, matches);
    }

    @Test
    void missingTargetAndDeletedCallerHaveDifferentErrors() {
        when(users.existsById(2L)).thenReturn(true);
        assertThatThrownBy(() -> service.swipe(2L, new SwipeRequest(1L, "like")))
                .isInstanceOfSatisfying(ApiException.class, e -> assertThat(e.getStatus().value()).isEqualTo(404));
        assertThatThrownBy(() -> service.swipe(1L, new SwipeRequest(2L, "like")))
                .isInstanceOfSatisfying(ApiException.class, e -> assertThat(e.getStatus().value()).isEqualTo(401));
        verifyNoInteractions(swipes, pairLikes, matches);
    }

    @Test
    void duplicateSwipeDoesNotOverwriteExistingAction() {
        givenUsers();
        when(swipes.existsBySwiperIdAndTargetId(1L, 2L)).thenReturn(true);
        assertThatThrownBy(() -> service.swipe(1L, new SwipeRequest(2L, "pass")))
                .isInstanceOfSatisfying(ApiException.class, e -> assertThat(e.getStatus().value()).isEqualTo(409));
        verify(swipes, never()).saveAndFlush(any());
        verifyNoInteractions(pairLikes, matches);
    }

    @Test
    void concurrentDuplicateRejectedByUniqueConstraintIsConflict() {
        givenUsers();
        doThrow(new DataIntegrityViolationException("uq_swipe_pair")).when(swipes).saveAndFlush(any());
        assertThatThrownBy(() -> service.swipe(1L, new SwipeRequest(2L, "like")))
                .isInstanceOfSatisfying(ApiException.class, e -> assertThat(e.getCode()).isEqualTo("ALREADY_SWIPED"));
        verifyNoInteractions(pairLikes, matches);
    }

    @Test
    void passDoesNotTouchPairLikes() {
        givenUsers();
        var result = service.swipe(1L, new SwipeRequest(2L, "pass"));
        assertThat(result.matched()).isFalse();
        assertThat(result.match()).isNull();
        verifyNoInteractions(pairLikes, matches);
    }

    @Test
    void oneSidedLikeDoesNotMatch() {
        givenUsers();
        when(pairLikes.likeAsLow(1L, 2L)).thenReturn(Optional.of(false));
        assertThat(service.swipe(1L, new SwipeRequest(2L, "like")).matched()).isFalse();
        verifyNoInteractions(matches);
    }

    @Test
    void mutualLikeFromHighSideCreatesMatch() {
        givenUsers();
        when(pairLikes.likeAsHigh(1L, 2L)).thenReturn(Optional.of(true));
        when(matches.createForMutualLike(any(), any())).thenAnswer(i ->
                Match.builder().id(20L).userA(i.getArgument(0)).userB(i.getArgument(1)).build());
        var result = service.swipe(2L, new SwipeRequest(1L, "like"));
        assertThat(result.match().id()).isEqualTo(20L);
        assertThat(result.match().withUserId()).isEqualTo(1L);
        verify(pairLikes, never()).likeAsLow(any(), any());
    }
}
