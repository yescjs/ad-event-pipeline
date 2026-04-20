package com.example.adevent.app.adapter.in.web;

import com.example.adevent.app.adapter.out.persistence.FailedEventJpaEntity;
import com.example.adevent.app.adapter.out.persistence.FailedEventJpaRepository;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.data.web.PageableDefault;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;

/**
 * DLQ(Dead Letter Queue) 운영 조회 API.
 *
 * 편의점 비유: "반품 장부(MariaDB failed_event_log)를 점장이 페이지 넘겨 조회하는 창구"
 *
 * 예시:
 *   GET /admin/failed-events                       → 최신순 20건
 *   GET /admin/failed-events?page=1&size=50        → 2페이지, 50건
 *   GET /admin/failed-events?sort=retryCount,desc  → 재시도 많은 순
 *
 * 왜 Entity를 그대로 직렬화하지 않고 DTO로 변환?
 * - Entity는 JPA 프록시 필드·감사 컬럼 등 API에 노출하고 싶지 않은 정보를 가질 수 있음
 * - 응답 스키마를 API 계약 차원에서 독립적으로 관리해야 이후 Entity 변경이 API 깨뜨림 방지
 */
@RestController
@RequestMapping("/admin/failed-events")
public class DlqAdminController {

    private final FailedEventJpaRepository repository;

    public DlqAdminController(FailedEventJpaRepository repository) {
        this.repository = repository;
    }

    @GetMapping
    public Page<FailedEventResponse> list(
            @PageableDefault(size = 20, sort = "loggedAt", direction = Sort.Direction.DESC)
            Pageable pageable) {
        return repository.findAll(pageable).map(FailedEventResponse::from);
    }

    public record FailedEventResponse(
        Long id,
        String eventId,
        String topic,
        String errorMessage,
        int retryCount,
        Instant loggedAt
    ) {
        public static FailedEventResponse from(FailedEventJpaEntity e) {
            return new FailedEventResponse(
                e.getId(),
                e.getEventId(),
                e.getTopic(),
                e.getErrorMessage(),
                e.getRetryCount(),
                e.getLoggedAt()
            );
        }
    }
}
