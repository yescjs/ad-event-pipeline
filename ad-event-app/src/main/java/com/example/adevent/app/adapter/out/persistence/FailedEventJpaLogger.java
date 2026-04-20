package com.example.adevent.app.adapter.out.persistence;

import com.example.adevent.domain.port.FailedEventLogger;
import org.springframework.context.annotation.Primary;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.UUID;

/**
 * MariaDB 영속화 기반 FailedEventLogger 어댑터.
 *
 * 편의점 비유: "배송 실패 → DLQ 재시도도 실패 → 매장 정식 장부(MariaDB)에 영구 기록"
 * → 점장이 DlqAdminController로 조회해서 원인 분석 / 수동 처리.
 *
 * @Primary: Spring이 여러 FailedEventLogger 후보 중 이것을 우선 선택.
 * → LoggingFailedEventLogger는 코드 삭제 없이 비활성화됨 (Day 5의 ClickHouseEventStorage와 동일한 패턴).
 */
@Component
@Primary
public class FailedEventJpaLogger implements FailedEventLogger {

    private final FailedEventJpaRepository repository;

    public FailedEventJpaLogger(FailedEventJpaRepository repository) {
        this.repository = repository;
    }

    @Override
    public void log(UUID eventId, String topic, String errorMessage, int retryCount) {
        FailedEventJpaEntity entity = new FailedEventJpaEntity(
            eventId != null ? eventId.toString() : null,
            topic,
            errorMessage,
            retryCount,
            Instant.now()
        );
        repository.save(entity);
    }
}
