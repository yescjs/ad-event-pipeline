package com.example.adevent.app.service;

import com.example.adevent.domain.event.AdEvent;
import com.example.adevent.domain.port.EventPublisher;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

/**
 * 광고 이벤트 처리 서비스 — 피처 토글로 동기/Kafka 모드 전환.
 *
 * 편의점 비유:
 * - sync 모드:  직원이 택배를 직접 배송까지 끝낸 후 "완료" 안내 (느림, Before 측정용)
 * - kafka 모드: 직원이 택배를 선반에 올리고 즉시 "접수 완료" 안내 (빠름, After 측정용)
 *
 * 왜 둘 다 만드나?
 * → Before/After 비교를 공정하게 하려면, 같은 API에서 처리 방식만 바꿔야 합니다.
 * → 설정 하나(app.event.publish.mode)로 전환 가능.
 */
@Service
public class AdEventService {

    private final EventPublisher kafkaPublisher;
    private final String mode;

    public AdEventService(
            EventPublisher kafkaPublisher,
            @Value("${app.event.publish.mode}") String mode) {
        this.kafkaPublisher = kafkaPublisher;
        this.mode = mode;
    }

    public void send(AdEvent event) {
        if ("sync".equals(mode)) {
            // Before 측정용: 동기 처리 (Day 8에서 MariaDB 직접 INSERT 추가 예정)
            // 현재는 Kafka 없이 로그만 남김 — Day 8에서 SyncEventStorage 구현
            throw new UnsupportedOperationException(
                "Sync mode storage not yet implemented — will be added in Day 8");
        } else {
            // After 측정용 (기본값): Kafka에 메시지 발행
            kafkaPublisher.publish(event);
        }
    }
}
