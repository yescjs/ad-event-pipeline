package com.example.adevent.domain.stats;

import org.junit.jupiter.api.Test;
import java.math.BigDecimal;
import java.time.Instant;

import static org.assertj.core.api.Assertions.*;

class CampaignCtrTest {

    @Test
    void ctr_normalCase_calculatesCorrectly() {
        HourlyStats stats = new HourlyStats(100L, Instant.now(), 50, 1000, BigDecimal.TEN);
        CampaignCtr ctr = CampaignCtr.from(stats);
        assertThat(ctr.ctrPercent()).isEqualByComparingTo("5.00");
    }

    @Test
    void ctr_zeroImpressions_returnsZero() {
        HourlyStats stats = new HourlyStats(100L, Instant.now(), 50, 0, BigDecimal.ZERO);
        CampaignCtr ctr = CampaignCtr.from(stats);
        assertThat(ctr.ctrPercent()).isEqualByComparingTo("0.00");
    }

    @Test
    void ctr_zeroClicks_returnsZero() {
        HourlyStats stats = new HourlyStats(100L, Instant.now(), 0, 1000, BigDecimal.ZERO);
        CampaignCtr ctr = CampaignCtr.from(stats);
        assertThat(ctr.ctrPercent()).isEqualByComparingTo("0.00");
    }

    @Test
    void ctr_highClickRate_calculatesCorrectly() {
        HourlyStats stats = new HourlyStats(100L, Instant.now(), 333, 1000, BigDecimal.TEN);
        CampaignCtr ctr = CampaignCtr.from(stats);
        assertThat(ctr.ctrPercent()).isEqualByComparingTo("33.30");
    }

    @Test
    void ctr_preservesCampaignId() {
        HourlyStats stats = new HourlyStats(42L, Instant.now(), 10, 100, BigDecimal.ONE);
        CampaignCtr ctr = CampaignCtr.from(stats);
        assertThat(ctr.campaignId()).isEqualTo(42L);
    }
}
