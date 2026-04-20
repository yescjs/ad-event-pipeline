package com.example.adevent.app.adapter.out.clickhouse;

import com.example.adevent.domain.stats.HourlyStats;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;

/**
 * ClickHouse Materialized View 조회 전담 Repository.
 *
 * 편의점 비유: "특수 장부(ClickHouse)에서 시간대별 합계를 뽑아내는 회계사"
 * → 이미 MV가 시간대별로 묶어놓은 결과를 읽기만 하면 끝. GROUP BY를 매번 돌리지 않음.
 *
 * 왜 SELECT ... GROUP BY + sum()인가?
 * - MV의 엔진은 SummingMergeTree — 같은 (campaign_id, event_hour)에 여러 row가 존재할 수 있음
 *   (백그라운드 merge가 아직 실행되지 않은 파티션)
 * - 조회 시 한 번 더 sum()으로 묶어야 "정확한 현재 집계"가 반환됨
 * - 이렇게 해도 MV가 이미 시간 단위 그래뉼러리티로 축소해 둔 상태이므로,
 *   원본 ad_events 대비 수백~수천 배 적은 row만 스캔 (Day 10의 핵심 측정 포인트)
 */
@Repository
public class ClickHouseStatsRepository {

    private static final String SELECT_HOURLY_STATS =
        "SELECT campaign_id, " +
        "       event_hour, " +
        "       sum(click_count) AS click_count, " +
        "       sum(impression_count) AS impression_count, " +
        "       sum(total_revenue) AS total_revenue " +
        "FROM ad_events_hourly " +
        "WHERE campaign_id = ? AND event_hour BETWEEN ? AND ? " +
        "GROUP BY campaign_id, event_hour " +
        "ORDER BY event_hour";

    private final JdbcTemplate jdbcTemplate;

    public ClickHouseStatsRepository(
            @Qualifier("clickHouseJdbcTemplate") JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    public List<HourlyStats> findByCampaign(long campaignId, Instant from, Instant to) {
        return jdbcTemplate.query(
            SELECT_HOURLY_STATS,
            (rs, rowNum) -> new HourlyStats(
                rs.getLong("campaign_id"),
                rs.getTimestamp("event_hour").toInstant(),
                rs.getLong("click_count"),
                rs.getLong("impression_count"),
                rs.getBigDecimal("total_revenue")
            ),
            campaignId,
            Timestamp.from(from),
            Timestamp.from(to)
        );
    }
}
