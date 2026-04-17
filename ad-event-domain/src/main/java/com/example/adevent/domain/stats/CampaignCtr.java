package com.example.adevent.domain.stats;

import java.math.BigDecimal;
import java.math.RoundingMode;

public record CampaignCtr(
    long campaignId,
    BigDecimal ctrPercent
) {
    public static CampaignCtr from(HourlyStats s) {
        BigDecimal ctr = s.impressionCount() == 0
            ? BigDecimal.ZERO.setScale(2)
            : BigDecimal.valueOf(s.clickCount())
                .multiply(BigDecimal.valueOf(100))
                .divide(BigDecimal.valueOf(s.impressionCount()), 2, RoundingMode.HALF_UP);
        return new CampaignCtr(s.campaignId(), ctr);
    }
}
