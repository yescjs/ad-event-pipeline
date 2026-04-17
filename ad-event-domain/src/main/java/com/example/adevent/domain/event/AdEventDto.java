package com.example.adevent.domain.event;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record AdEventDto(
    UUID eventId,
    long campaignId,
    long userId,
    EventType eventType,
    Instant eventTime,
    long adUnitId,
    DeviceType deviceType,
    String countryCode,
    BigDecimal revenue
) {
    public static AdEventDto fromDomain(AdEvent e) {
        return new AdEventDto(e.eventId(), e.campaignId(), e.userId(), e.eventType(),
            e.eventTime(), e.adUnitId(), e.deviceType(), e.countryCode(), e.revenue());
    }

    public AdEvent toDomain() {
        return AdEvent.builder().eventId(eventId).campaignId(campaignId).userId(userId)
            .eventType(eventType).eventTime(eventTime).adUnitId(adUnitId)
            .deviceType(deviceType).countryCode(countryCode).revenue(revenue).build();
    }
}
