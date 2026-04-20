package com.example.adevent.app.adapter.out.persistence;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;

/**
 * 배송 불가 택배 장부 (MariaDB 영속화).
 *
 * 편의점 비유: "배송 실패 + 재시도도 실패 → 매장 장부에 영구 기록"
 * → 나중에 점장이 조회해서 원인 분석 / 환불 처리 대상 확인.
 *
 * 왜 MariaDB인가? (설계 판단)
 * - ClickHouse는 OLAP(대량 집계 분석) 특화 — 1건 조회/수정은 느림
 * - 실패 이벤트는 "운영 조회"가 핵심이므로 OLTP DB(MariaDB)가 적합
 * - 건당 조회·페이지네이션·수정 플래그 운영 전제라면 JPA가 가장 자연스러움
 */
@Entity
@Table(name = "failed_event_log")
public class FailedEventJpaEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "event_id", length = 36)
    private String eventId;

    @Column(name = "topic", length = 100, nullable = false)
    private String topic;

    @Column(name = "error_message", length = 2000)
    private String errorMessage;

    @Column(name = "retry_count", nullable = false)
    private int retryCount;

    @Column(name = "logged_at", nullable = false)
    private Instant loggedAt;

    protected FailedEventJpaEntity() {
        // JPA 기본 생성자
    }

    public FailedEventJpaEntity(String eventId, String topic, String errorMessage, int retryCount, Instant loggedAt) {
        this.eventId = eventId;
        this.topic = topic;
        this.errorMessage = errorMessage;
        this.retryCount = retryCount;
        this.loggedAt = loggedAt;
    }

    public Long getId() { return id; }
    public String getEventId() { return eventId; }
    public String getTopic() { return topic; }
    public String getErrorMessage() { return errorMessage; }
    public int getRetryCount() { return retryCount; }
    public Instant getLoggedAt() { return loggedAt; }
}
