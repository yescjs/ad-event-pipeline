package com.example.adevent.app.service;

import com.example.adevent.domain.event.AdEvent;
import com.example.adevent.domain.event.DeviceType;
import com.example.adevent.domain.event.EventType;
import com.example.adevent.domain.port.EventPublisher;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.*;

/**
 * AdEventService 단위 테스트 — 피처 토글 동작 검증.
 *
 * 외부 의존성 없이 순수 단위 테스트.
 * EventPublisher를 직접 구현(람다)하여 Kafka 없이도 검증 가능.
 * → 이것이 도메인 모듈에서 인터페이스(port)를 분리한 이유!
 */
class AdEventServiceTest {

    @Test
    void send_kafkaMode_callsPublisher() {
        // Given: Kafka 모드 + 발행 여부를 기록하는 가짜 Publisher
        AtomicReference<AdEvent> published = new AtomicReference<>();
        EventPublisher fakePublisher = published::set;
        AdEventService service = new AdEventService(fakePublisher, "kafka");

        // When: 이벤트 전송
        AdEvent event = sampleEvent();
        service.send(event);

        // Then: Publisher가 호출되었는가?
        assertThat(published.get()).isEqualTo(event);
    }

    @Test
    void send_syncMode_throwsNotYetImplemented() {
        // Given: Sync 모드 (Day 8에서 구현 예정)
        EventPublisher fakePublisher = e -> {};
        AdEventService service = new AdEventService(fakePublisher, "sync");

        // When/Then: 아직 구현 안 됐으므로 에러
        assertThatThrownBy(() -> service.send(sampleEvent()))
            .isInstanceOf(UnsupportedOperationException.class)
            .hasMessageContaining("Sync mode");
    }

    private AdEvent sampleEvent() {
        return AdEvent.builder()
            .eventId(UUID.randomUUID())
            .campaignId(100L)
            .userId(1L)
            .eventType(EventType.CLICK)
            .eventTime(Instant.now())
            .adUnitId(50L)
            .deviceType(DeviceType.MOBILE)
            .countryCode("KR")
            .revenue(BigDecimal.valueOf(0.50))
            .build();
    }
}
