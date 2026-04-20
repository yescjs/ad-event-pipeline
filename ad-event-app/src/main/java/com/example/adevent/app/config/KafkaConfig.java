package com.example.adevent.app.config;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.*;
import org.springframework.kafka.listener.ContainerProperties;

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

    // ============================================================
    // Consumer 설정 — "대기 선반에서 택배를 꺼내는 규칙"
    // ============================================================

    @Bean
    public ConsumerFactory<String, String> consumerFactory() {
        Map<String, Object> props = new HashMap<>();

        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);

        // 메시지 키/값을 문자열로 역직렬화 (JSON 문자열을 받을 것)
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

        // Consumer Group ID — 같은 그룹의 Consumer끼리 파티션을 나눠 가짐
        // 편의점 비유: "배송 1팀" 이름표. 같은 팀원끼리 선반 칸을 분담
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "ad-event-consumer");

        // 자동 커밋 끄기 — 처리 성공 후에만 수동으로 "확인" 신호를 보냄
        // 편의점 비유: 택배 배송 완료 후에만 "처리 완료" 도장
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

        // 처음 시작 시 가장 오래된 메시지부터 읽기
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        // 한 번에 가져올 최대 메시지 수 (배치 누적 단위와 맞춤)
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 100);

        return new DefaultKafkaConsumerFactory<>(props);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> kafkaListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, String> factory =
            new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory());

        // MANUAL_IMMEDIATE: 코드에서 ack.acknowledge() 호출할 때만 오프셋 커밋
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);

        // 배치 리스너 활성화 — Consumer 메서드가 List<ConsumerRecord<...>>를 받으려면 필수
        // 이 설정 없으면 Spring이 레코드를 1건씩 전달하려다 ClassCastException 발생
        factory.setBatchListener(true);

        // 파티션 3개 = Consumer 스레드 3개로 병렬 처리
        factory.setConcurrency(3);

        return factory;
    }
}
