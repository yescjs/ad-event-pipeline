package com.example.adevent.domain.stats;

import java.math.BigDecimal;
import java.time.Instant;

public record HourlyStats(
    long campaignId,
    Instant eventHour,
    long clickCount,
    long impressionCount,
    BigDecimal totalRevenue
) {}
