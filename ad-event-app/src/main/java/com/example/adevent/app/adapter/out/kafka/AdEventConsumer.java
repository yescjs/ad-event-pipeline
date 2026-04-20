package com.example.adevent.app.adapter.out.kafka;

import com.example.adevent.domain.event.AdEvent;
import com.example.adevent.domain.event.AdEventDto;
import com.example.adevent.app.service.EventBatchAccumulator;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * Kafka Consumer — 대기 선반에서 택배를 꺼내 카트에 담는 배송 팀원.
 *
 * 편의점 비유:
 * - @KafkaListener = "대기 선반 앞에서 대기하는 배송 팀원"
 * - 택배(메시지)가 오면 → JSON → AdEvent 변환 → 카트(accumulator)에 담기
 * - 카트가 100건 차면 → 자동으로 배송(bulkInsert)
 * - poll 끝나면 → 잔여분 flush + 수동 확인(ack)
 * - 처리 실패 시 → 반품 선반(DLQ)로 이동
 */
@Component
public class AdEventConsumer {

    private static final Logger log = LoggerFactory.getLogger(AdEventConsumer.class);

    private final EventBatchAccumulator accumulator;
    private final ObjectMapper objectMapper;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final String dlqTopic;

    public AdEventConsumer(
            EventBatchAccumulator accumulator,
            ObjectMapper objectMapper,
            KafkaTemplate<String, String> kafkaTemplate,
            @Value("${kafka.topics.dlq}") String dlqTopic) {
        this.accumulator = accumulator;
        this.objectMapper = objectMapper;
        this.kafkaTemplate = kafkaTemplate;
        this.dlqTopic = dlqTopic;
    }

    /**
     * ad.click.events, ad.impression.events 두 토픽에서 메시지를 읽음.
     * 한 번에 최대 100건씩 가져옴 (MAX_POLL_RECORDS_CONFIG).
     */
    @KafkaListener(
        topics = {"${kafka.topics.click}", "${kafka.topics.impression}"},
        groupId = "ad-event-consumer"
    )
    public void consume(List<ConsumerRecord<String, String>> records, Acknowledgment ack) {
        log.info("Received {} records from Kafka", records.size());

        for (ConsumerRecord<String, String> record : records) {
            try {
                // 1. JSON → DTO → 도메인 객체 변환
                AdEventDto dto = objectMapper.readValue(record.value(), AdEventDto.class);
                AdEvent event = dto.toDomain();

                // 2. 카트에 담기 (100건 차면 자동 flush)
                accumulator.add(event);

            } catch (Exception e) {
                // 3. 변환 실패 → DLQ로 이동
                log.error("Failed to process record from topic={}, partition={}, offset={}",
                    record.topic(), record.partition(), record.offset(), e);
                sendToDlq(record);
            }
        }

        // 4. 이번 poll에서 100건 미만이었으면 잔여분 flush
        accumulator.flush();

        // 5. 모든 처리 완료 후 수동 확인 (offset commit)
        // → "이 메시지들은 처리 완료했으니 다시 보내지 마세요"
        ack.acknowledge();
    }

    /**
     * 처리 실패한 메시지를 DLQ 토픽으로 전송.
     * 편의점 비유: "배송 실패한 택배를 반품 선반에 올림"
     */
    private void sendToDlq(ConsumerRecord<String, String> record) {
        try {
            kafkaTemplate.send(dlqTopic, record.key(), record.value());
            log.warn("Sent failed record to DLQ: topic={}, key={}", record.topic(), record.key());
        } catch (Exception e) {
            log.error("Failed to send to DLQ", e);
        }
    }
}
