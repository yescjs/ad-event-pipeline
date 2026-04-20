package com.example.adevent.app.service;

import com.example.adevent.app.adapter.out.clickhouse.ClickHouseStatsRepository;
import com.example.adevent.domain.stats.CampaignCtr;
import com.example.adevent.domain.stats.HourlyStats;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * CampaignStatsService 단위 테스트 — Repository mock + CTR 변환 검증.
 */
class CampaignStatsServiceTest {

    private final ClickHouseStatsRepository repo = mock(ClickHouseStatsRepository.class);
    private final CampaignStatsService service = new CampaignStatsService(repo);

    private final Instant from = Instant.parse("2026-04-21T00:00:00Z");
    private final Instant to = Instant.parse("2026-04-21T23:00:00Z");

    @Test
    void getHourlyStats_returnsRepositoryResult() {
        List<HourlyStats> stub = List.of(
            new HourlyStats(100L, from, 10L, 100L, new BigDecimal("5.00"))
        );
        when(repo.findByCampaign(100L, from, to)).thenReturn(stub);

        List<HourlyStats> result = service.getHourlyStats(100L, from, to);

        assertThat(result).isEqualTo(stub);
    }

    @Test
    void getCtr_convertsHourlyStatsToCampaignCtr() {
        // 10 clicks / 100 impressions → 10.00%
        when(repo.findByCampaign(100L, from, to)).thenReturn(List.of(
            new HourlyStats(100L, from, 10L, 100L, new BigDecimal("5.00"))
        ));

        List<CampaignCtr> ctrs = service.getCtr(100L, from, to);

        assertThat(ctrs).hasSize(1);
        assertThat(ctrs.get(0).campaignId()).isEqualTo(100L);
        assertThat(ctrs.get(0).ctrPercent()).isEqualByComparingTo("10.00");
    }

    @Test
    void getCtr_zeroImpressions_returnsZeroCtr() {
        // Impression이 0이면 CTR 계산 불가 → 0.00으로 안전 반환
        when(repo.findByCampaign(100L, from, to)).thenReturn(List.of(
            new HourlyStats(100L, from, 5L, 0L, BigDecimal.ZERO)
        ));

        List<CampaignCtr> ctrs = service.getCtr(100L, from, to);

        assertThat(ctrs.get(0).ctrPercent()).isEqualByComparingTo("0.00");
    }
}
