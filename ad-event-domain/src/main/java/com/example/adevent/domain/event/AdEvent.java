package com.example.adevent.domain.event;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record AdEvent(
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
    public AdEvent {
        if (countryCode == null || countryCode.length() != 2) {
            throw new IllegalArgumentException("country_code must be 2 chars");
        }
        if (revenue == null || revenue.signum() < 0) {
            throw new IllegalArgumentException("revenue must be >= 0");
        }
    }

    public static Builder builder() { return new Builder(); }

    public static class Builder {
        private UUID eventId;
        private long campaignId;
        private long userId;
        private EventType eventType;
        private Instant eventTime;
        private long adUnitId;
        private DeviceType deviceType;
        private String countryCode;
        private BigDecimal revenue;

        public Builder eventId(UUID v) { this.eventId = v; return this; }
        public Builder campaignId(long v) { this.campaignId = v; return this; }
        public Builder userId(long v) { this.userId = v; return this; }
        public Builder eventType(EventType v) { this.eventType = v; return this; }
        public Builder eventTime(Instant v) { this.eventTime = v; return this; }
        public Builder adUnitId(long v) { this.adUnitId = v; return this; }
        public Builder deviceType(DeviceType v) { this.deviceType = v; return this; }
        public Builder countryCode(String v) { this.countryCode = v; return this; }
        public Builder revenue(BigDecimal v) { this.revenue = v; return this; }

        public AdEvent build() {
            return new AdEvent(eventId, campaignId, userId, eventType, eventTime,
                adUnitId, deviceType, countryCode, revenue);
        }
    }
}
