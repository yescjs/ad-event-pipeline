package com.example.adevent.app.adapter.in.web;

import com.example.adevent.app.adapter.out.persistence.FailedEventJpaEntity;
import com.example.adevent.app.adapter.out.persistence.FailedEventJpaRepository;
import org.junit.jupiter.api.Test;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageImpl;
import org.springframework.data.domain.Pageable;

import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * DlqAdminController 단위 테스트 — Repository mock + DTO 변환 검증.
 */
class DlqAdminControllerTest {

    @Test
    void list_returnsEntityMappedToDto() {
        // Given: Repository가 Page<Entity> 반환
        FailedEventJpaRepository repo = mock(FailedEventJpaRepository.class);
        Instant loggedAt = Instant.parse("2026-04-21T09:00:00Z");
        FailedEventJpaEntity entity = new FailedEventJpaEntity(
            "11111111-1111-1111-1111-111111111111",
            "ad.event.dlq",
            "Kafka timeout",
            1,
            loggedAt
        );
        when(repo.findAll(any(Pageable.class)))
            .thenReturn(new PageImpl<>(List.of(entity)));

        DlqAdminController controller = new DlqAdminController(repo);

        // When
        Page<DlqAdminController.FailedEventResponse> page = controller.list(Pageable.unpaged());

        // Then — Entity → DTO 변환 검증
        assertThat(page.getContent()).hasSize(1);
        DlqAdminController.FailedEventResponse dto = page.getContent().get(0);
        assertThat(dto.eventId()).isEqualTo("11111111-1111-1111-1111-111111111111");
        assertThat(dto.topic()).isEqualTo("ad.event.dlq");
        assertThat(dto.errorMessage()).isEqualTo("Kafka timeout");
        assertThat(dto.retryCount()).isEqualTo(1);
        assertThat(dto.loggedAt()).isEqualTo(loggedAt);
    }
}
