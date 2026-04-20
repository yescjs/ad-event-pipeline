package com.example.adevent.app.adapter.out.persistence;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

/**
 * FailedEventJpaLogger 단위 테스트.
 *
 * Repository를 Mockito로 대체 — 실제 MariaDB 없이 어댑터 동작 검증.
 * → Entity 필드 매핑이 올바른지, retryCount/errorMessage가 정확히 들어가는지.
 */
class FailedEventJpaLoggerTest {

    private FailedEventJpaRepository repo;
    private FailedEventJpaLogger logger;

    @BeforeEach
    void setUp() {
        repo = mock(FailedEventJpaRepository.class);
        logger = new FailedEventJpaLogger(repo);
    }

    @Test
    void log_persistsEntityWithAllFields() {
        // Given
        UUID eventId = UUID.randomUUID();
        Instant before = Instant.now();

        // When
        logger.log(eventId, "ad.event.dlq", "Kafka timeout", 1);

        // Then — 저장된 엔티티 필드 검증
        ArgumentCaptor<FailedEventJpaEntity> captor = ArgumentCaptor.forClass(FailedEventJpaEntity.class);
        verify(repo).save(captor.capture());
        FailedEventJpaEntity saved = captor.getValue();

        assertThat(saved.getEventId()).isEqualTo(eventId.toString());
        assertThat(saved.getTopic()).isEqualTo("ad.event.dlq");
        assertThat(saved.getErrorMessage()).isEqualTo("Kafka timeout");
        assertThat(saved.getRetryCount()).isEqualTo(1);
        assertThat(saved.getLoggedAt()).isAfterOrEqualTo(before);
    }

    @Test
    void log_nullEventId_persistsAsNull() {
        // DLQ에서 JSON 파싱 실패 시 eventId가 null일 수 있음 — 여전히 기록은 되어야 함
        logger.log(null, "ad.event.dlq", "JSON parse error", 1);

        ArgumentCaptor<FailedEventJpaEntity> captor = ArgumentCaptor.forClass(FailedEventJpaEntity.class);
        verify(repo).save(captor.capture());
        assertThat(captor.getValue().getEventId()).isNull();
    }
}
