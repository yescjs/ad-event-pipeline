package com.example.adevent.domain.event;

import org.junit.jupiter.api.Test;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.*;

class AdEventTest {

    @Test
    void create_validClickEvent_succeeds() {
        AdEvent event = baseBuilder().build();

        assertThat(event.eventType()).isEqualTo(EventType.CLICK);
        assertThat(event.countryCode()).isEqualTo("KR");
        assertThat(event.revenue()).isEqualByComparingTo("0.50");
    }

    @Test
    void create_impressionEvent_succeeds() {
        AdEvent event = baseBuilder().eventType(EventType.IMPRESSION).build();
        assertThat(event.eventType()).isEqualTo(EventType.IMPRESSION);
    }

    @Test
    void create_invalidCountryCode_tooLong_throws() {
        assertThatThrownBy(() -> baseBuilder().countryCode("KOR").build())
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("country_code must be 2 chars");
    }

    @Test
    void create_nullCountryCode_throws() {
        assertThatThrownBy(() -> baseBuilder().countryCode(null).build())
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("country_code must be 2 chars");
    }

    @Test
    void create_negativeRevenue_throws() {
        assertThatThrownBy(() -> baseBuilder().revenue(BigDecimal.valueOf(-1)).build())
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("revenue must be >= 0");
    }

    @Test
    void create_zeroRevenue_succeeds() {
        AdEvent event = baseBuilder().revenue(BigDecimal.ZERO).build();
        assertThat(event.revenue()).isEqualByComparingTo("0");
    }

    @Test
    void builder_producesEqualRecords() {
        UUID id = UUID.randomUUID();
        Instant now = Instant.now();
        AdEvent a = AdEvent.builder().eventId(id).campaignId(1L).userId(2L)
            .eventType(EventType.CLICK).eventTime(now).adUnitId(3L)
            .deviceType(DeviceType.MOBILE).countryCode("KR")
            .revenue(BigDecimal.ONE).build();
        AdEvent b = AdEvent.builder().eventId(id).campaignId(1L).userId(2L)
            .eventType(EventType.CLICK).eventTime(now).adUnitId(3L)
            .deviceType(DeviceType.MOBILE).countryCode("KR")
            .revenue(BigDecimal.ONE).build();
        assertThat(a).isEqualTo(b);
    }

    private AdEvent.Builder baseBuilder() {
        return AdEvent.builder()
            .eventId(UUID.randomUUID()).campaignId(100L).userId(1L)
            .eventType(EventType.CLICK).eventTime(Instant.now())
            .adUnitId(50L).deviceType(DeviceType.MOBILE)
            .countryCode("KR").revenue(BigDecimal.valueOf(0.50));
    }
}
