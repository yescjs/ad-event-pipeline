package com.example.adevent.app.service;

import com.example.adevent.app.adapter.out.clickhouse.ClickHouseStatsRepository;
import com.example.adevent.domain.stats.CampaignCtr;
import com.example.adevent.domain.stats.HourlyStats;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.List;

/**
 * 캠페인 통계 조회 사용 사례.
 *
 * 편의점 비유: 회계사(Repository)가 뽑아준 시간대별 합계 데이터를
 * 점장이 원하는 지표(CTR)로 가공.
 *
 * 왜 얇은가?
 * - CTR 계산은 도메인 record CampaignCtr.from()이 담당 (순수 계산 + 단위 테스트 용이)
 * - Service는 Repository 호출 + 변환 체인만 조립
 * - 추후 "캠페인 요약(조회수+CTR+ROI)" 같은 복합 응답이 생기면 여기서 조립
 */
@Service
public class CampaignStatsService {

    private final ClickHouseStatsRepository repository;

    public CampaignStatsService(ClickHouseStatsRepository repository) {
        this.repository = repository;
    }

    public List<HourlyStats> getHourlyStats(long campaignId, Instant from, Instant to) {
        return repository.findByCampaign(campaignId, from, to);
    }

    public List<CampaignCtr> getCtr(long campaignId, Instant from, Instant to) {
        return getHourlyStats(campaignId, from, to).stream()
            .map(CampaignCtr::from)
            .toList();
    }
}
