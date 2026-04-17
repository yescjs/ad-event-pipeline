package com.example.adevent.domain.event;

import org.junit.jupiter.api.Test;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.*;

class AdEventDtoTest {

    @Test
    void fromDomain_preservesAllFields() {
        AdEvent original = sampleEvent();
        AdEventDto dto = AdEventDto.fromDomain(original);

        assertThat(dto.eventId()).isEqualTo(original.eventId());
        assertThat(dto.campaignId()).isEqualTo(original.campaignId());
        assertThat(dto.eventType()).isEqualTo(original.eventType());
        assertThat(dto.revenue()).isEqualByComparingTo(original.revenue());
    }

    @Test
    void roundTrip_domainToDtoToDomain_equals() {
        AdEvent original = sampleEvent();
        AdEvent restored = AdEventDto.fromDomain(original).toDomain();
        assertThat(restored).isEqualTo(original);
    }

    private AdEvent sampleEvent() {
        return AdEvent.builder()
            .eventId(UUID.fromString("550e8400-e29b-41d4-a716-446655440000"))
            .campaignId(100L).userId(1L)
            .eventType(EventType.CLICK)
            .eventTime(Instant.parse("2026-04-16T10:00:00Z"))
            .adUnitId(50L).deviceType(DeviceType.MOBILE)
            .countryCode("KR").revenue(BigDecimal.valueOf(0.50))
            .build();
    }
}
