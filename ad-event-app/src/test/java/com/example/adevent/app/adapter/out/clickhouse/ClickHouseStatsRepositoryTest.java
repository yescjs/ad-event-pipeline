package com.example.adevent.app.adapter.out.clickhouse;

import com.example.adevent.domain.stats.HourlyStats;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;

import java.math.BigDecimal;
import java.sql.ResultSet;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * ClickHouseStatsRepository 단위 테스트.
 *
 * 왜 통합 테스트 대신 mock으로?
 * - Testcontainers ClickHouse 시동은 ~30초 소모 → TDD 사이클에 부적합
 * - 실제 ClickHouse 적재·집계 검증은 Day 10 시나리오 B에서 1M 데이터로 수행
 * - 여기서는 "SQL 구조 + 파라미터 바인딩 + RowMapper 매핑"이라는 단위 관심사만 검증
 *
 * SummingMergeTree 주의점:
 * - 같은 (campaign_id, event_hour) 키에 여러 row가 남을 수 있음 (백그라운드 merge 미완료 시)
 * - 그래서 SELECT에서 GROUP BY + sum()으로 한 번 더 묶어야 정확한 집계 반환
 */
class ClickHouseStatsRepositoryTest {

    @Test
    void findByCampaign_issuesQueryWithCorrectSqlAndParameters() {
        // Given
        JdbcTemplate jdbc = mock(JdbcTemplate.class);
        when(jdbc.query(anyString(), any(RowMapper.class), any(), any(), any()))
            .thenReturn(List.of());
        ClickHouseStatsRepository repo = new ClickHouseStatsRepository(jdbc);
        Instant from = Instant.parse("2026-04-21T00:00:00Z");
        Instant to = Instant.parse("2026-04-21T23:59:59Z");

        // When
        repo.findByCampaign(100L, from, to);

        // Then — SQL + 파라미터 바인딩 순서 검증
        ArgumentCaptor<String> sqlCaptor = ArgumentCaptor.forClass(String.class);
        verify(jdbc).query(
            sqlCaptor.capture(),
            any(RowMapper.class),
            eq(100L),
            eq(Timestamp.from(from)),
            eq(Timestamp.from(to))
        );
        String sql = sqlCaptor.getValue();
        assertThat(sql).contains("ad_events_hourly");
        assertThat(sql).contains("campaign_id = ?");
        assertThat(sql).contains("event_hour BETWEEN ? AND ?");
        // SummingMergeTree merge 보정
        assertThat(sql).contains("GROUP BY");
        assertThat(sql).contains("sum(click_count)");
        assertThat(sql).contains("ORDER BY event_hour");
    }

    @Test
    void rowMapper_mapsResultSetToHourlyStats() throws Exception {
        // ResultSet → HourlyStats 매핑 검증 (RowMapper를 꺼내 직접 호출)
        JdbcTemplate jdbc = mock(JdbcTemplate.class);
        ClickHouseStatsRepository repo = new ClickHouseStatsRepository(jdbc);

        Instant hour = Instant.parse("2026-04-21T10:00:00Z");
        ResultSet rs = mock(ResultSet.class);
        when(rs.getLong("campaign_id")).thenReturn(100L);
        when(rs.getTimestamp("event_hour")).thenReturn(Timestamp.from(hour));
        when(rs.getLong("click_count")).thenReturn(5L);
        when(rs.getLong("impression_count")).thenReturn(20L);
        when(rs.getBigDecimal("total_revenue")).thenReturn(new BigDecimal("2.50"));

        // When — RowMapper 캡처 후 직접 호출
        ArgumentCaptor<RowMapper<HourlyStats>> mapperCaptor = ArgumentCaptor.forClass(RowMapper.class);
        when(jdbc.query(anyString(), mapperCaptor.capture(), any(), any(), any()))
            .thenReturn(List.of());
        repo.findByCampaign(100L, hour, hour);
        HourlyStats mapped = mapperCaptor.getValue().mapRow(rs, 0);

        // Then
        assertThat(mapped.campaignId()).isEqualTo(100L);
        assertThat(mapped.eventHour()).isEqualTo(hour);
        assertThat(mapped.clickCount()).isEqualTo(5L);
        assertThat(mapped.impressionCount()).isEqualTo(20L);
        assertThat(mapped.totalRevenue()).isEqualByComparingTo("2.50");
    }
}
