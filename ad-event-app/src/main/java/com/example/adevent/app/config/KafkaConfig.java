package com.example.adevent.app.config;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;

import java.util.HashMap;
import java.util.Map;

/**
 * Kafka Producer 설정.
 *
 * 편의점 비유: "대기 선반(Kafka)에 택배를 올려놓는 규칙" 설정.
 * - 어떤 선반에 올릴지 (bootstrap-servers)
 * - 택배 라벨을 어떻게 쓸지 (serializer)
 * - 택배를 잃어버리지 않도록 보장 (acks=all, idempotent)
 */
@Configuration
public class KafkaConfig {

    @Value("${kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Bean
    public ProducerFactory<String, String> producerFactory() {
        Map<String, Object> props = new HashMap<>();

        // Kafka 서버 주소
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);

        // 메시지 키/값을 문자열로 직렬화 (JSON 문자열을 보낼 것)
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);

        // acks=all: 모든 복제본이 메시지를 받았을 때만 "발행 성공" 반환
        // → 메시지 유실 방지 (편의점 비유: 택배가 선반에 확실히 올라갔는지 확인)
        props.put(ProducerConfig.ACKS_CONFIG, "all");

        // idempotent: 네트워크 재시도 시 같은 메시지가 중복 발행되지 않도록 보장
        // → "같은 택배를 두 번 접수하지 않는다"
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);

        // 네트워크 실패 시 최대 3번 재시도
        props.put(ProducerConfig.RETRIES_CONFIG, 3);

        // idempotent + acks=all 일 때 권장값
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);

        return new DefaultKafkaProducerFactory<>(props);
    }

    @Bean
    public KafkaTemplate<String, String> kafkaTemplate() {
        return new KafkaTemplate<>(producerFactory());
    }
}
