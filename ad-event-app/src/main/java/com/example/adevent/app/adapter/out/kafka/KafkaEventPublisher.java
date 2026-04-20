package com.example.adevent.app.adapter.out.kafka;

import com.example.adevent.domain.event.AdEvent;
import com.example.adevent.domain.event.AdEventDto;
import com.example.adevent.domain.event.EventType;
import com.example.adevent.domain.port.EventPublisher;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/**
 * Kafka로 광고 이벤트를 발행하는 어댑터.
 *
 * 편의점 비유: "접수 직원이 택배를 대기 선반에 올리는 행위".
 * - 클릭 이벤트 → ad.click.events 선반
 * - 노출 이벤트 → ad.impression.events 선반
 * - 선반의 어느 칸에 놓을지는 campaign_id로 결정 (같은 캠페인은 같은 칸)
 */
@Component
public class KafkaEventPublisher implements EventPublisher {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final String clickTopic;
    private final String impressionTopic;

    public KafkaEventPublisher(
            KafkaTemplate<String, String> kafkaTemplate,
            ObjectMapper objectMapper,
            @Value("${kafka.topics.click}") String clickTopic,
            @Value("${kafka.topics.impression}") String impressionTopic) {
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
        this.clickTopic = clickTopic;
        this.impressionTopic = impressionTopic;
    }

    @Override
    public void publish(AdEvent event) {
        // 1. 이벤트 타입에 따라 올릴 선반(토픽) 결정
        String topic = event.eventType() == EventType.CLICK ? clickTopic : impressionTopic;

        // 2. 선반의 어느 칸(파티션)에 놓을지 = campaign_id를 키로 사용
        //    같은 캠페인의 이벤트는 같은 칸에 → 순서 보장
        String key = String.valueOf(event.campaignId());

        try {
            // 3. 택배 라벨 작성 = AdEvent → JSON 문자열 변환
            String json = objectMapper.writeValueAsString(AdEventDto.fromDomain(event));

            // 4. 선반에 올리기 = Kafka에 메시지 발행
            kafkaTemplate.send(topic, key, json);
        } catch (Exception e) {
            throw new IllegalStateException("Failed to publish ad event to Kafka", e);
        }
    }
}
