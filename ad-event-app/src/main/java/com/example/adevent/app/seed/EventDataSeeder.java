package com.example.adevent.app.seed;

import com.example.adevent.domain.event.AdEvent;
import com.example.adevent.domain.event.DeviceType;
import com.example.adevent.domain.event.EventType;
import com.example.adevent.domain.port.EventStorage;
import net.datafaker.Faker;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.stream.IntStream;

/**
 * ClickHouse 대량 시드 러너.
 *
 * 편의점 비유: "손님 100만 명이 한꺼번에 몰려오는 시뮬레이션"
 * → Day 10 시나리오 B(Materialized View 효과 측정)를 위한 데이터 준비 도구.
 *
 * 왜 @Profile("seed")?
 * - 평소에는 이 빈이 등록조차 안 됨 → 운영/테스트 환경에 영향 없음
 * - 시딩 전용 커맨드라인 실행: `SPRING_PROFILES_ACTIVE=seed ./gradlew bootRun`
 *
 * 왜 Kafka를 건너뛰고 Storage를 직접 호출?
 * - 100만 건을 Kafka로 흘리면 Consumer 대기열 + DLQ 처리가 폭주
 * - 시드 목적은 "ClickHouse에 적재된 상태"를 만드는 것 → 우회가 합리적
 *
 * 배치 크기 10,000:
 * - ClickHouse 공식 권장: 100 ~ 100,000 범위
 * - 너무 작으면 INSERT 트랜잭션 오버헤드 (JDBC 네트워크 왕복)
 * - 너무 크면 JDBC PreparedStatement 메모리 폭주
 * - 10k는 "달콤한 지점" — 100만 건을 100 batch로 분할
 */
@Component
@Profile("seed")
public class EventDataSeeder implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(EventDataSeeder.class);

    private static final int BATCH_SIZE = 10_000;
    private static final DeviceType[] DEVICE_TYPES = DeviceType.values();

    private final EventStorage storage;
    private final ApplicationContext context;
    private final Faker faker = new Faker();

    @Value("${app.seed.count:1000000}")
    private int count;

    public EventDataSeeder(EventStorage storage, ApplicationContext context) {
        this.storage = storage;
        this.context = context;
    }

    @Override
    public void run(ApplicationArguments args) {
        long start = System.currentTimeMillis();
        log.info("[Seeder] Starting: target={} events, batch={}", count, BATCH_SIZE);

        for (int i = 0; i < count; i += BATCH_SIZE) {
            int size = Math.min(BATCH_SIZE, count - i);
            List<AdEvent> batch = IntStream.range(0, size).parallel()
                .mapToObj(j -> randomEvent())
                .toList();
            storage.bulkInsert(batch);

            int done = i + size;
            if (done % 100_000 == 0 || done == count) {
                log.info("[Seeder] {} / {} ({}%)", done, count, done * 100 / count);
            }
        }

        long elapsedMs = System.currentTimeMillis() - start;
        log.info("[Seeder] Done: seeded {} events in {} ms ({} events/sec)",
            count, elapsedMs, count * 1000L / Math.max(elapsedMs, 1));

        // Kafka Listener 스레드가 데몬이 아니므로 명시적 종료가 필요 (seed 프로필 전용).
        System.exit(SpringApplication.exit(context, () -> 0));
    }

    private AdEvent randomEvent() {
        return AdEvent.builder()
            .eventId(UUID.randomUUID())
            .campaignId(faker.number().numberBetween(1L, 11L))            // 10개 캠페인
            .userId(faker.number().numberBetween(1L, 100_001L))           // 10만 명 사용자
            .eventType(faker.bool().bool() ? EventType.CLICK : EventType.IMPRESSION)
            .eventTime(Instant.now().minusSeconds(faker.number().numberBetween(0, 86_400 * 7))) // 최근 7일
            .adUnitId(faker.number().numberBetween(1L, 51L))              // 50개 광고 유닛
            .deviceType(DEVICE_TYPES[faker.number().numberBetween(0, DEVICE_TYPES.length)])
            .countryCode("KR")
            .revenue(BigDecimal.valueOf(faker.number().randomDouble(2, 0, 5)))
            .build();
    }
}
