package com.example.adevent.app.adapter.out.clickhouse;

import com.example.adevent.domain.event.AdEvent;
import com.example.adevent.domain.port.EventStorage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.sql.Timestamp;
import java.util.List;

/**
 * ClickHouse에 광고 이벤트를 배치 저장하는 어댑터.
 *
 * 편의점 비유: "진짜 배송 트럭" — 배송 카트(accumulator)에서 받은 택배 100건을
 * 한 번에 ClickHouse 특수 장부에 기록하는 역할.
 *
 * @Primary: InMemoryEventStorage보다 우선 사용됨.
 * → Day 4의 임시 창고를 이 진짜 트럭이 대체하는 것.
 * → InMemoryEventStorage는 코드 삭제 없이 자동으로 비활성화됨 (Spring의 @Primary 우선순위).
 */
@Component
@Primary
public class ClickHouseEventStorage implements EventStorage {

    private static final Logger log = LoggerFactory.getLogger(ClickHouseEventStorage.class);

    private static final String INSERT_SQL =
        "INSERT INTO ad_events (event_id, campaign_id, user_id, event_type, " +
        "event_time, ad_unit_id, device_type, country_code, revenue) " +
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)";

    private final JdbcTemplate jdbcTemplate;

    public ClickHouseEventStorage(
            @Qualifier("clickHouseJdbcTemplate") JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    /**
     * 광고 이벤트를 ClickHouse에 배치 INSERT.
     *
     * 왜 배치?
     * - ClickHouse는 1건씩 INSERT하면 느림 (행 단위가 아니라 컬럼 단위 저장이라)
     * - 100건씩 묶어서 한 번에 넣으면 훨씬 빠름
     * - EventBatchAccumulator가 100건 모아서 이 메서드를 호출
     *
     * INSERT 후 Materialized View(ad_events_hourly)가 자동으로 시간대별 집계를 업데이트함.
     * → 별도 집계 로직 불필요 — ClickHouse가 알아서 해줌!
     */
    @Override
    public void bulkInsert(List<AdEvent> events) {
        if (events.isEmpty()) return;

        jdbcTemplate.batchUpdate(INSERT_SQL, events, events.size(), (ps, event) -> {
            ps.setString(1, event.eventId().toString());
            ps.setLong(2, event.campaignId());
            ps.setLong(3, event.userId());
            ps.setString(4, event.eventType().name());
            ps.setTimestamp(5, Timestamp.from(event.eventTime()));
            ps.setLong(6, event.adUnitId());
            ps.setString(7, event.deviceType().name());
            ps.setString(8, event.countryCode());
            ps.setBigDecimal(9, event.revenue());
        });

        log.info("[ClickHouse] Stored {} events", events.size());
    }
}
