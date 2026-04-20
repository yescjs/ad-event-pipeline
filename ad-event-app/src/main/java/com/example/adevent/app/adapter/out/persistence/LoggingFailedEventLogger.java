package com.example.adevent.app.adapter.out.persistence;

import com.example.adevent.domain.port.FailedEventLogger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.UUID;

/**
 * 임시 실패 이력 로거 — Day 5에서 JPA Entity + Repository로 교체 예정.
 *
 * 편의점 비유: "배송 불가 택배를 메모장에 적어두기"
 * → 아직 정식 장부(MariaDB)에 연결 안 했으니, 로그로만 기록.
 */
@Component
public class LoggingFailedEventLogger implements FailedEventLogger {

    private static final Logger log = LoggerFactory.getLogger(LoggingFailedEventLogger.class);

    @Override
    public void log(UUID eventId, String topic, String errorMessage, int retryCount) {
        log.warn("[FAILED EVENT] eventId={}, topic={}, retryCount={}, error={}",
            eventId, topic, retryCount, errorMessage);
    }
}
