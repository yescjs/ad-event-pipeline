package com.example.adevent.app.adapter.out.kafka;

import com.example.adevent.domain.event.AdEventDto;
import com.example.adevent.domain.port.EventStorage;
import com.example.adevent.domain.port.FailedEventLogger;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.UUID;

/**
 * DLQ Consumer — 반품 선반에서 택배를 꺼내 1회 재배송 시도.
 *
 * 편의점 비유:
 * - 반품 선반(DLQ)에 올라온 택배를 한 번 더 배송 시도
 * - 성공 → 정상 처리 완료
 * - 또 실패 → "배송 불가" 기록 (MariaDB FailedEventLog)
 *
 * 왜 1회만? (면접 답변 카드)
 * - 광고 이벤트는 "손실 허용도 < 중복 허용도"이고 운영 가시성이 핵심
 * - 트랜지언트 에러(네트워크 일시 장애)는 대부분 1회로 회복
 * - 영구 에러(잘못된 데이터)는 재시도해도 계속 실패 → 빠른 알람이 더 중요
 * - 003 휴머스온 알림 시스템은 전송 보장이 핵심이라 3회 재시도 → 도메인별 트레이드오프
 */
@Component
public class DlqConsumer {

    private static final Logger log = LoggerFactory.getLogger(DlqConsumer.class);

    private final EventStorage storage;
    private final FailedEventLogger failedEventLogger;
    private final ObjectMapper objectMapper;

    public DlqConsumer(
            EventStorage storage,
            FailedEventLogger failedEventLogger,
            ObjectMapper objectMapper) {
        this.storage = storage;
        this.failedEventLogger = failedEventLogger;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(
        topics = "${kafka.topics.dlq}",
        groupId = "ad-event-dlq"
    )
    public void consumeDlq(List<ConsumerRecord<String, String>> records, Acknowledgment ack) {
        log.info("DLQ: Processing {} failed records", records.size());

        for (ConsumerRecord<String, String> record : records) {
            UUID eventId = null;
            try {
                // 1회 재시도: JSON → 도메인 변환 → 저장
                AdEventDto dto = objectMapper.readValue(record.value(), AdEventDto.class);
                eventId = dto.eventId();
                storage.bulkInsert(List.of(dto.toDomain()));
                log.info("DLQ: Successfully reprocessed event {}", eventId);

            } catch (Exception e) {
                // 재시도도 실패 → FAILED 기록
                log.error("DLQ: Retry failed for event {}", eventId, e);
                failedEventLogger.log(
                    eventId,
                    record.topic(),
                    e.getMessage(),
                    1  // retry count
                );
            }
        }

        ack.acknowledge();
    }
}
