package com.example.heartlink.recommendation;

import com.example.heartlink.common.error.ApiException;
import com.example.heartlink.entity.User;
import com.example.heartlink.recommendation.dto.RecommendationResponse;
import com.example.heartlink.repository.UserRepository;
import org.junit.jupiter.api.Test;
import org.springframework.data.domain.PageRequest;
import java.util.List;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

class RecommendationServiceTests {
    final UserRepository users = mock(UserRepository.class);
    final RecommendationService service = new RecommendationService(users);

    @Test
    void rejectsOutOfRangeLimitsBeforeQuerying() {
        for (int limit : new int[]{-1, 0, 51}) {
            assertThatThrownBy(() -> service.list(1L, limit, 0)).isInstanceOfSatisfying(ApiException.class,
                    e -> assertThat(e.getStatus().value()).isEqualTo(400));
        }
        verifyNoInteractions(users);
    }

    @Test
    void deletedUserCannotReadRecommendations() {
        assertThatThrownBy(() -> service.list(1L, 20, 0)).isInstanceOfSatisfying(ApiException.class,
                e -> assertThat(e.getStatus().value()).isEqualTo(401));
    }

    @Test
    void mapsPublicProfileAndSupportsEmptyList() {
        when(users.existsById(1L)).thenReturn(true);
        when(users.findRecommendations(1L, 0L, PageRequest.of(0, 1))).thenReturn(List.of(
                User.builder().id(2L).name("Binh").bio("Hello").email("private@example.com").build()));
        var result = service.list(1L, 1, 0);
        assertThat(result.items()).hasSize(1);
        assertThat(result.items().getFirst().id()).isEqualTo(2L);
        when(users.findRecommendations(1L, 0L, PageRequest.of(0, 1))).thenReturn(List.of());
        assertThat(service.list(1L, 1, 0).items()).isEmpty();
    }

    static List<User> ids(long... ids) {
        return java.util.Arrays.stream(ids).mapToObj(id -> User.builder().id(id).name("u" + id).build()).toList();
    }

    @Test
    void likersComeFirstThenRestWithoutDuplicates() {
        when(users.existsById(1L)).thenReturn(true);
        when(users.findLikers(1L, PageRequest.of(0, 4))).thenReturn(ids(9, 3));
        when(users.findRecommendations(1L, 0L, PageRequest.of(0, 4))).thenReturn(ids(2, 3, 4, 5));
        assertThat(service.list(1L, 4, 0).items()).extracting(RecommendationResponse.Profile::id)
                .containsExactly(9L, 3L, 2L, 4L);
    }

    @Test
    void cursorStartsAfterAndMovesToLastIdOrderedProfile() {
        when(users.existsById(1L)).thenReturn(true);
        when(users.findLikers(1L, PageRequest.of(0, 3))).thenReturn(ids(90));
        when(users.findRecommendations(1L, 40L, PageRequest.of(0, 3))).thenReturn(ids(41, 45, 47));
        var page = service.list(1L, 3, 40);
        assertThat(page.items()).extracting(RecommendationResponse.Profile::id).containsExactly(90L, 41L, 45L);
        assertThat(page.nextAfter()).isEqualTo(45L);
    }

    @Test
    void cursorStaysWhenLikersFillThePageOrNothingIsLeft() {
        when(users.existsById(1L)).thenReturn(true);
        when(users.findLikers(1L, PageRequest.of(0, 1))).thenReturn(ids(7));
        assertThat(service.list(1L, 1, 40).nextAfter()).isEqualTo(40L);
        when(users.findLikers(1L, PageRequest.of(0, 2))).thenReturn(List.of());
        when(users.findRecommendations(1L, 40L, PageRequest.of(0, 2))).thenReturn(List.of());
        var page = service.list(1L, 2, 40);
        assertThat(page.items()).isEmpty();
        assertThat(page.nextAfter()).isEqualTo(40L);
    }

    @Test
    void likersFillingTheLimitSkipTheSecondQuery() {
        when(users.existsById(1L)).thenReturn(true);
        when(users.findLikers(1L, PageRequest.of(0, 2))).thenReturn(ids(7, 8));
        assertThat(service.list(1L, 2, 0).items()).extracting(RecommendationResponse.Profile::id)
                .containsExactly(7L, 8L);
        verify(users, never()).findRecommendations(any(), anyLong(), any());
    }
}
