# 007 광고 이벤트 스트리밍 파이프라인 — 구현 계획

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 인라이플 미디어/대용량 데이터 파이프라인 트랙 채용공고 갭 3개(Kafka 필수·ClickHouse 우대·Grafana 우대)를 단일 광고 이벤트 파이프라인 구현으로 해소하고, 자기소개서에 어필할 Before/After 측정 수치를 확보한다.

**Architecture:** Spring Boot 3.x + Spring Kafka + ClickHouse JDBC + MariaDB(JPA) + Prometheus + Grafana로 광고 이벤트(클릭/노출)를 비동기 수집·적재·집계하는 파이프라인. Gradle 멀티 모듈 2개로 도메인-인프라 분리(헥사고널 일부 적용). Docker Compose로 6개 컨테이너 1-shot 기동.

**Tech Stack:** Java 17, Spring Boot 3.2, Spring Kafka 3.1, Kafka 3.5 (Confluent 7.5), ClickHouse 24.x, clickhouse-jdbc 0.6.5, MariaDB 11.x, Prometheus, Grafana 10.x, Docker Compose, Gradle 멀티 모듈, Testcontainers, JUnit 5, k6.

**Spec:** `docs/superpowers/specs/2026-04-16-007-ad-event-pipeline-design.md`

---

## File Structure

### 모듈: `ad-event-domain` (외부 의존성 없는 순수 도메인)
```
ad-event-domain/src/main/java/com/example/adevent/domain/
├── event/AdEvent.java                # 도메인 객체
├── event/EventType.java              # Enum: CLICK, IMPRESSION
├── event/DeviceType.java             # Enum: MOBILE, DESKTOP, TABLET
├── event/AdEventDto.java             # Kafka 직렬화 DTO
├── campaign/Campaign.java            # 도메인 객체 (JPA Entity는 app 모듈)
├── campaign/CampaignStatus.java      # Enum
├── stats/HourlyStats.java            # 집계 결과 객체
├── stats/CampaignCtr.java            # CTR 계산 결과 객체
├── port/EventPublisher.java          # 인터페이스
├── port/EventStorage.java            # 인터페이스
└── port/FailedEventLogger.java       # 인터페이스

ad-event-domain/src/test/java/...     # 도메인 단위 테스트 (TDD 100%)
```

### 모듈: `ad-event-app` (Spring Boot 실행체 + 어댑터)
```
ad-event-app/src/main/java/com/example/adevent/app/
├── AdEventApplication.java           # @SpringBootApplication
├── config/KafkaConfig.java
├── config/ClickHouseConfig.java
├── config/PrometheusConfig.java
├── config/DataSourceConfig.java
├── adapter/in/web/AdEventController.java
├── adapter/in/web/CampaignStatsController.java
├── adapter/in/web/DlqAdminController.java
├── adapter/out/kafka/KafkaEventPublisher.java
├── adapter/out/kafka/AdEventConsumer.java
├── adapter/out/kafka/DlqConsumer.java
├── adapter/out/clickhouse/ClickHouseEventStorage.java
├── adapter/out/clickhouse/ClickHouseStatsRepository.java
├── adapter/out/persistence/CampaignJpaEntity.java
├── adapter/out/persistence/CampaignJpaRepository.java
├── adapter/out/persistence/FailedEventJpaEntity.java
├── adapter/out/persistence/FailedEventJpaLogger.java
├── service/AdEventService.java
├── service/CampaignStatsService.java
├── service/EventBatchAccumulator.java
└── seed/EventDataSeeder.java         # @Profile("seed")

ad-event-app/src/main/resources/
├── application.yml
├── application-sync.yml              # Before 시나리오 (피처 토글)
├── application-kafka.yml             # After 시나리오
└── application-seed.yml              # 100만 건 시드용

ad-event-app/src/test/java/...        # 통합 테스트 (Testcontainers)
```

### 인프라
```
docker/
├── docker-compose.yml                # 6개 컨테이너
├── kafka/init-topics.sh              # Topic 자동 생성
├── clickhouse/init-clickhouse.sql    # 스키마 + MV DDL
├── prometheus/prometheus.yml         # 스크레이핑 설정
└── grafana/provisioning/
    ├── datasources/prometheus.yml
    └── dashboards/ad-event.json      # 3개 패널

k6/
├── scenario-a.js                     # 시나리오 A 부하 스크립트
└── scenario-b-query.js               # 시나리오 B 쿼리 측정 스크립트
```

### 산출물
```
benchmark_a.md                        # Day 8 시나리오 A 결과
benchmark_b.md                        # Day 10 시나리오 B 결과
README.md                             # Day 11 작성
LEARNING_NOTES.md                     # 누적 학습 노트 (006 패턴)
WHAT_I_BUILT.md                       # 자소서 어필용 요약 (006 패턴)
```

---

# Day 1 — 인프라 + 멀티 모듈 초기화

**완료 기준**: `docker compose up -d` 성공, 6개 컨테이너 헬스체크 PASS, `./gradlew build` 통과, git init + 첫 commit.

### Task 1.1: 프로젝트 폴더에 git init + .gitignore

**Files:**
- Create: `.gitignore`

- [ ] **Step 1: git init**

```bash
cd "D:/40_learning/44_coding_test/resume/05_실습프로젝트/projects/007_kafka_clickhouse_grafana_광고이벤트파이프라인"
git init
git config user.name "최진순"
git config user.email "ariadnepfieffer932@hotmail.com"
```

- [ ] **Step 2: .gitignore 작성**

```gitignore
# Gradle
.gradle/
build/
*/build/
gradle/wrapper/gradle-wrapper.jar.bak

# IntelliJ
.idea/
*.iml
*.iws

# Docker volumes
docker/data/
docker-mounts/

# Logs
*.log
logs/

# OS
.DS_Store
Thumbs.db

# Local config
application-local.yml
.env
```

- [ ] **Step 3: 첫 commit (spec + plan)**

```bash
git add .gitignore docs/
git commit -m "chore(007): init project with design spec and implementation plan"
```

### Task 1.2: Gradle 멀티 모듈 초기화

**Files:**
- Create: `settings.gradle`
- Create: `build.gradle` (root)
- Create: `ad-event-domain/build.gradle`
- Create: `ad-event-app/build.gradle`
- Create: `gradle/wrapper/gradle-wrapper.properties`

- [ ] **Step 1: Gradle wrapper 생성**

```bash
gradle wrapper --gradle-version 8.5
```

- [ ] **Step 2: settings.gradle**

```groovy
rootProject.name = 'ad-event-pipeline'
include 'ad-event-domain'
include 'ad-event-app'
```

- [ ] **Step 3: 루트 build.gradle**

```groovy
plugins {
    id 'java'
    id 'org.springframework.boot' version '3.2.4' apply false
    id 'io.spring.dependency-management' version '1.1.4' apply false
}

allprojects {
    group = 'com.example.adevent'
    version = '0.1.0'

    repositories {
        mavenCentral()
    }
}

subprojects {
    apply plugin: 'java'

    java {
        toolchain {
            languageVersion = JavaLanguageVersion.of(17)
        }
    }

    test {
        useJUnitPlatform()
    }
}
```

- [ ] **Step 4: ad-event-domain/build.gradle**

```groovy
dependencies {
    testImplementation 'org.junit.jupiter:junit-jupiter:5.10.2'
    testImplementation 'org.assertj:assertj-core:3.25.3'
}
```

- [ ] **Step 5: ad-event-app/build.gradle**

```groovy
plugins {
    id 'org.springframework.boot'
    id 'io.spring.dependency-management'
}

dependencies {
    implementation project(':ad-event-domain')
    implementation 'org.springframework.boot:spring-boot-starter-web'
    implementation 'org.springframework.boot:spring-boot-starter-data-jpa'
    implementation 'org.springframework.boot:spring-boot-starter-actuator'
    implementation 'org.springframework.kafka:spring-kafka:3.1.4'
    implementation 'com.clickhouse:clickhouse-jdbc:0.6.5:all'
    implementation 'org.mariadb.jdbc:mariadb-java-client:3.3.3'
    implementation 'io.micrometer:micrometer-registry-prometheus'
    implementation 'com.fasterxml.jackson.core:jackson-databind'
    implementation 'net.datafaker:datafaker:2.1.0'

    testImplementation 'org.springframework.boot:spring-boot-starter-test'
    testImplementation 'org.springframework.kafka:spring-kafka-test'
    testImplementation 'org.testcontainers:junit-jupiter:1.19.7'
    testImplementation 'org.testcontainers:kafka:1.19.7'
    testImplementation 'org.testcontainers:clickhouse:1.19.7'
    testImplementation 'org.testcontainers:mariadb:1.19.7'
}
```

- [ ] **Step 6: 빌드 확인**

```bash
./gradlew build
```
Expected: BUILD SUCCESSFUL (테스트는 아직 없음)

- [ ] **Step 7: commit**

```bash
git add settings.gradle build.gradle ad-event-domain/ ad-event-app/ gradle/ gradlew gradlew.bat
git commit -m "build(007): scaffold gradle multi-module structure"
```

### Task 1.3: Docker Compose 작성 (6개 컨테이너)

**Files:**
- Create: `docker/docker-compose.yml`
- Create: `docker/kafka/init-topics.sh`
- Create: `docker/clickhouse/init-clickhouse.sql`
- Create: `docker/prometheus/prometheus.yml`
- Create: `docker/grafana/provisioning/datasources/prometheus.yml`

- [ ] **Step 1: docker/docker-compose.yml**

```yaml
version: '3.8'

services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.5.3
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000
    ports:
      - "2181:2181"

  kafka:
    image: confluentinc/cp-kafka:7.5.3
    depends_on: [zookeeper]
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:9092,PLAINTEXT_HOST://0.0.0.0:9093
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092,PLAINTEXT_HOST://host.docker.internal:9093
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_HEAP_OPTS: "-Xms512m -Xmx1g"
    ports:
      - "9093:9093"
    healthcheck:
      test: ["CMD", "kafka-topics", "--bootstrap-server", "localhost:9092", "--list"]
      interval: 10s
      timeout: 5s
      retries: 5

  kafka-init:
    image: confluentinc/cp-kafka:7.5.3
    depends_on:
      kafka:
        condition: service_healthy
    volumes:
      - ./kafka/init-topics.sh:/init-topics.sh
    command: ["bash", "/init-topics.sh"]

  clickhouse:
    image: clickhouse/clickhouse-server:24.3
    ports:
      - "8123:8123"  # HTTP
      - "9000:9000"  # Native
    environment:
      CLICKHOUSE_DB: ad_events
      CLICKHOUSE_USER: ad_user
      CLICKHOUSE_PASSWORD: ad_pass
    volumes:
      - ./clickhouse/init-clickhouse.sql:/docker-entrypoint-initdb.d/init.sql
    ulimits:
      nofile:
        soft: 262144
        hard: 262144
    deploy:
      resources:
        limits:
          memory: 2.5G
    healthcheck:
      test: ["CMD", "wget", "--spider", "-q", "http://localhost:8123/ping"]
      interval: 10s
      timeout: 5s
      retries: 5

  mariadb:
    image: mariadb:11.3
    environment:
      MARIADB_ROOT_PASSWORD: root_pass
      MARIADB_DATABASE: ad_meta
      MARIADB_USER: ad_user
      MARIADB_PASSWORD: ad_pass
    ports:
      - "3306:3306"
    healthcheck:
      test: ["CMD", "healthcheck.sh", "--connect", "--innodb_initialized"]
      interval: 10s
      timeout: 5s
      retries: 5

  prometheus:
    image: prom/prometheus:v2.51.0
    ports:
      - "9090:9090"
    volumes:
      - ./prometheus/prometheus.yml:/etc/prometheus/prometheus.yml
    extra_hosts:
      - "host.docker.internal:host-gateway"

  grafana:
    image: grafana/grafana:10.4.2
    depends_on: [prometheus]
    ports:
      - "3000:3000"
    environment:
      GF_SECURITY_ADMIN_PASSWORD: admin
      GF_AUTH_ANONYMOUS_ENABLED: "true"
      GF_AUTH_ANONYMOUS_ORG_ROLE: Admin
    volumes:
      - ./grafana/provisioning:/etc/grafana/provisioning
```

- [ ] **Step 2: docker/kafka/init-topics.sh**

```bash
#!/bin/bash
set -e

KAFKA_BROKER=kafka:9092

create_topic() {
  kafka-topics --bootstrap-server $KAFKA_BROKER \
    --create --if-not-exists \
    --topic $1 --partitions $2 --replication-factor 1 \
    --config retention.ms=$3
}

create_topic ad.click.events 3 604800000
create_topic ad.impression.events 3 604800000
create_topic ad.event.dlq 1 2592000000

echo "Topics created"
kafka-topics --bootstrap-server $KAFKA_BROKER --list
```

- [ ] **Step 3: docker/clickhouse/init-clickhouse.sql**

```sql
CREATE DATABASE IF NOT EXISTS ad_events;

USE ad_events;

CREATE TABLE IF NOT EXISTS ad_events (
    event_id UUID,
    campaign_id UInt64,
    user_id UInt64,
    event_type Enum8('CLICK' = 1, 'IMPRESSION' = 2),
    event_time DateTime64(3),
    ad_unit_id UInt64,
    device_type Enum8('MOBILE' = 1, 'DESKTOP' = 2, 'TABLET' = 3),
    country_code FixedString(2),
    revenue Decimal(10, 2)
)
ENGINE = MergeTree()
PARTITION BY toYYYYMMDD(event_time)
ORDER BY (campaign_id, event_time, event_id)
SETTINGS index_granularity = 8192;

CREATE MATERIALIZED VIEW IF NOT EXISTS ad_events_hourly
ENGINE = SummingMergeTree()
PARTITION BY toYYYYMM(event_hour)
ORDER BY (campaign_id, event_hour)
AS SELECT
    campaign_id,
    toStartOfHour(event_time) AS event_hour,
    countIf(event_type = 'CLICK') AS click_count,
    countIf(event_type = 'IMPRESSION') AS impression_count,
    sum(revenue) AS total_revenue
FROM ad_events
GROUP BY campaign_id, event_hour;
```

- [ ] **Step 4: docker/prometheus/prometheus.yml**

```yaml
global:
  scrape_interval: 5s

scrape_configs:
  - job_name: 'ad-event-app'
    metrics_path: '/actuator/prometheus'
    static_configs:
      - targets: ['host.docker.internal:8080']
```

- [ ] **Step 5: docker/grafana/provisioning/datasources/prometheus.yml**

```yaml
apiVersion: 1

datasources:
  - name: Prometheus
    type: prometheus
    access: proxy
    url: http://prometheus:9090
    isDefault: true
```

- [ ] **Step 6: 기동 확인**

```bash
cd docker
docker compose up -d
sleep 30
docker compose ps
```
Expected: 6개 서비스 모두 `Up (healthy)` 또는 `Up`

- [ ] **Step 7: 헬스체크 검증**

```bash
# Kafka
docker exec docker-kafka-1 kafka-topics --bootstrap-server localhost:9092 --list
# Expected: ad.click.events, ad.impression.events, ad.event.dlq

# ClickHouse
curl http://localhost:8123/ping
# Expected: Ok.

# MariaDB
docker exec docker-mariadb-1 mariadb -u ad_user -pad_pass ad_meta -e "SELECT 1"

# Prometheus
curl -s http://localhost:9090/-/ready
# Expected: Prometheus Server is Ready.

# Grafana
curl -s http://localhost:3000/api/health
# Expected: {"database":"ok",...}
```

- [ ] **Step 8: commit**

```bash
git add docker/
git commit -m "infra(007): docker compose with 6 containers (kafka, clickhouse, mariadb, prometheus, grafana)"
```

### Task 1.4: 헬스체크 스크립트

**Files:**
- Create: `scripts/health.sh`

- [ ] **Step 1: 작성**

```bash
#!/bin/bash
echo "=== Container status ==="
docker compose -f docker/docker-compose.yml ps

echo "=== Kafka topics ==="
docker exec docker-kafka-1 kafka-topics --bootstrap-server localhost:9092 --list

echo "=== ClickHouse ping ==="
curl -s http://localhost:8123/ping

echo "=== MariaDB ==="
docker exec docker-mariadb-1 mariadb -u ad_user -pad_pass ad_meta -e "SELECT VERSION()"

echo "=== Grafana ==="
curl -s http://localhost:3000/api/health
```

- [ ] **Step 2: 실행 권한 + 검증**

```bash
chmod +x scripts/health.sh
./scripts/health.sh
```

- [ ] **Step 3: commit**

```bash
git add scripts/
git commit -m "infra(007): add health check script"
```

---

# Day 2 — 도메인 모듈 작성 (TDD 100%)

**완료 기준**: `ad-event-domain` 단위 테스트 100% 통과, 외부 의존성 0건.

### Task 2.1: AdEvent 도메인 객체 (TDD)

**Files:**
- Create: `ad-event-domain/src/test/java/com/example/adevent/domain/event/AdEventTest.java`
- Create: `ad-event-domain/src/main/java/com/example/adevent/domain/event/AdEvent.java`
- Create: `ad-event-domain/src/main/java/com/example/adevent/domain/event/EventType.java`
- Create: `ad-event-domain/src/main/java/com/example/adevent/domain/event/DeviceType.java`

- [ ] **Step 1: 실패 테스트 작성**

```java
// AdEventTest.java
package com.example.adevent.domain.event;

import org.junit.jupiter.api.Test;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;
import static org.assertj.core.api.Assertions.*;

class AdEventTest {
    @Test
    void create_validClickEvent_succeeds() {
        AdEvent event = AdEvent.builder()
            .eventId(UUID.randomUUID())
            .campaignId(100L)
            .userId(1L)
            .eventType(EventType.CLICK)
            .eventTime(Instant.parse("2026-04-16T10:00:00Z"))
            .adUnitId(50L)
            .deviceType(DeviceType.MOBILE)
            .countryCode("KR")
            .revenue(BigDecimal.valueOf(0.50))
            .build();

        assertThat(event.eventType()).isEqualTo(EventType.CLICK);
        assertThat(event.revenue()).isEqualTo(BigDecimal.valueOf(0.50));
    }

    @Test
    void create_invalidCountryCode_throws() {
        assertThatThrownBy(() -> baseBuilder().countryCode("KOR").build())
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("country_code must be 2 chars");
    }

    @Test
    void create_negativeRevenue_throws() {
        assertThatThrownBy(() -> baseBuilder().revenue(BigDecimal.valueOf(-1)).build())
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("revenue must be >= 0");
    }

    private AdEvent.Builder baseBuilder() {
        return AdEvent.builder()
            .eventId(UUID.randomUUID()).campaignId(1L).userId(1L)
            .eventType(EventType.CLICK).eventTime(Instant.now())
            .adUnitId(1L).deviceType(DeviceType.MOBILE)
            .countryCode("KR").revenue(BigDecimal.ZERO);
    }
}
```

- [ ] **Step 2: 컴파일 실패 확인**

```bash
./gradlew :ad-event-domain:test
```
Expected: COMPILATION ERROR (AdEvent, EventType, DeviceType 미정의)

- [ ] **Step 3: Enum 작성**

```java
// EventType.java
package com.example.adevent.domain.event;

public enum EventType { CLICK, IMPRESSION }
```

```java
// DeviceType.java
package com.example.adevent.domain.event;

public enum DeviceType { MOBILE, DESKTOP, TABLET }
```

- [ ] **Step 4: AdEvent 작성**

```java
// AdEvent.java
package com.example.adevent.domain.event;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record AdEvent(
    UUID eventId,
    long campaignId,
    long userId,
    EventType eventType,
    Instant eventTime,
    long adUnitId,
    DeviceType deviceType,
    String countryCode,
    BigDecimal revenue
) {
    public AdEvent {
        if (countryCode == null || countryCode.length() != 2) {
            throw new IllegalArgumentException("country_code must be 2 chars");
        }
        if (revenue == null || revenue.signum() < 0) {
            throw new IllegalArgumentException("revenue must be >= 0");
        }
    }

    public static Builder builder() { return new Builder(); }

    public static class Builder {
        private UUID eventId; private long campaignId; private long userId;
        private EventType eventType; private Instant eventTime; private long adUnitId;
        private DeviceType deviceType; private String countryCode; private BigDecimal revenue;

        public Builder eventId(UUID v) { this.eventId = v; return this; }
        public Builder campaignId(long v) { this.campaignId = v; return this; }
        public Builder userId(long v) { this.userId = v; return this; }
        public Builder eventType(EventType v) { this.eventType = v; return this; }
        public Builder eventTime(Instant v) { this.eventTime = v; return this; }
        public Builder adUnitId(long v) { this.adUnitId = v; return this; }
        public Builder deviceType(DeviceType v) { this.deviceType = v; return this; }
        public Builder countryCode(String v) { this.countryCode = v; return this; }
        public Builder revenue(BigDecimal v) { this.revenue = v; return this; }

        public AdEvent build() {
            return new AdEvent(eventId, campaignId, userId, eventType, eventTime,
                adUnitId, deviceType, countryCode, revenue);
        }
    }
}
```

- [ ] **Step 5: 테스트 통과 확인**

```bash
./gradlew :ad-event-domain:test
```
Expected: PASS (3 tests)

- [ ] **Step 6: commit**

```bash
git add ad-event-domain/
git commit -m "feat(domain): add AdEvent with validation (TDD)"
```

### Task 2.2: AdEventDto + Jackson 직렬화 테스트 (TDD)

**Files:**
- Create: `ad-event-domain/src/test/java/com/example/adevent/domain/event/AdEventDtoTest.java`
- Create: `ad-event-domain/src/main/java/com/example/adevent/domain/event/AdEventDto.java`

- [ ] **Step 1: 실패 테스트**

```java
package com.example.adevent.domain.event;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.assertThat;

class AdEventDtoTest {
    private final ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule());

    @Test
    void roundTrip_preservesAllFields() throws Exception {
        AdEvent original = AdEvent.builder().eventId(java.util.UUID.randomUUID())
            .campaignId(100L).userId(1L).eventType(EventType.CLICK)
            .eventTime(java.time.Instant.parse("2026-04-16T10:00:00Z"))
            .adUnitId(50L).deviceType(DeviceType.MOBILE)
            .countryCode("KR").revenue(java.math.BigDecimal.valueOf(0.50))
            .build();

        AdEventDto dto = AdEventDto.fromDomain(original);
        String json = mapper.writeValueAsString(dto);
        AdEventDto restored = mapper.readValue(json, AdEventDto.class);
        AdEvent back = restored.toDomain();

        assertThat(back).isEqualTo(original);
    }
}
```

- [ ] **Step 2: 실패 확인 → AdEventDto 작성**

```java
package com.example.adevent.domain.event;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record AdEventDto(
    @JsonProperty("event_id") UUID eventId,
    @JsonProperty("campaign_id") long campaignId,
    @JsonProperty("user_id") long userId,
    @JsonProperty("event_type") EventType eventType,
    @JsonProperty("event_time") Instant eventTime,
    @JsonProperty("ad_unit_id") long adUnitId,
    @JsonProperty("device_type") DeviceType deviceType,
    @JsonProperty("country_code") String countryCode,
    @JsonProperty("revenue") BigDecimal revenue
) {
    public static AdEventDto fromDomain(AdEvent e) {
        return new AdEventDto(e.eventId(), e.campaignId(), e.userId(), e.eventType(),
            e.eventTime(), e.adUnitId(), e.deviceType(), e.countryCode(), e.revenue());
    }

    public AdEvent toDomain() {
        return AdEvent.builder().eventId(eventId).campaignId(campaignId).userId(userId)
            .eventType(eventType).eventTime(eventTime).adUnitId(adUnitId)
            .deviceType(deviceType).countryCode(countryCode).revenue(revenue).build();
    }
}
```

- [ ] **Step 3: 테스트 통과 + commit**

```bash
./gradlew :ad-event-domain:test
git add ad-event-domain/
git commit -m "feat(domain): add AdEventDto with Jackson serialization (TDD)"
```

### Task 2.3: Campaign + CampaignStatus (TDD)

**Files:**
- Create test + impl for `Campaign`, `CampaignStatus`

- [ ] **Step 1~5: TDD 사이클** — Campaign(id, name, advertiserId, status), CampaignStatus(ACTIVE, PAUSED). 검증: status 변경 메서드(`activate()`, `pause()`).

- [ ] **Step 6: commit** `feat(domain): add Campaign aggregate (TDD)`

### Task 2.4: HourlyStats + CampaignCtr (TDD)

**Files:**
- Create test + impl for `HourlyStats`, `CampaignCtr`

- [ ] **Step 1: 실패 테스트**

```java
@Test
void ctr_calculatesClicksOverImpressions() {
    HourlyStats stats = new HourlyStats(100L, Instant.now(), 50, 1000, BigDecimal.TEN);
    CampaignCtr ctr = CampaignCtr.from(stats);
    assertThat(ctr.ctrPercent()).isEqualByComparingTo("5.00");
}

@Test
void ctr_zeroImpressions_returnsZero() {
    HourlyStats stats = new HourlyStats(100L, Instant.now(), 50, 0, BigDecimal.ZERO);
    CampaignCtr ctr = CampaignCtr.from(stats);
    assertThat(ctr.ctrPercent()).isEqualByComparingTo("0.00");
}
```

- [ ] **Step 2~5: 구현 + 통과**

```java
public record HourlyStats(long campaignId, Instant eventHour, long clickCount,
    long impressionCount, BigDecimal totalRevenue) {}

public record CampaignCtr(long campaignId, BigDecimal ctrPercent) {
    public static CampaignCtr from(HourlyStats s) {
        BigDecimal ctr = s.impressionCount() == 0
            ? BigDecimal.ZERO.setScale(2)
            : BigDecimal.valueOf(s.clickCount())
                .multiply(BigDecimal.valueOf(100))
                .divide(BigDecimal.valueOf(s.impressionCount()), 2, java.math.RoundingMode.HALF_UP);
        return new CampaignCtr(s.campaignId(), ctr);
    }
}
```

- [ ] **Step 6: commit** `feat(domain): add HourlyStats and CampaignCtr (TDD)`

### Task 2.5: Port 인터페이스 3개 (테스트 면제 — 인터페이스만)

**Files:**
- Create: `port/EventPublisher.java`, `port/EventStorage.java`, `port/FailedEventLogger.java`

- [ ] **Step 1: 작성**

```java
public interface EventPublisher {
    void publish(AdEvent event);
}

public interface EventStorage {
    void bulkInsert(java.util.List<AdEvent> events);
}

public interface FailedEventLogger {
    void log(java.util.UUID eventId, String topic, String errorMessage, int retryCount);
}
```

- [ ] **Step 2: commit** `feat(domain): add port interfaces for hexagonal isolation`

### Task 2.6: 도메인 모듈 빌드 + 커버리지 확인

- [ ] **Step 1: 빌드 + 테스트**

```bash
./gradlew :ad-event-domain:test --info
```
Expected: 모든 테스트 통과, 단위 테스트만 (외부 의존성 0)

- [ ] **Step 2: Day 2 완료 commit**

```bash
git add .
git commit -m "milestone(007): Day 2 complete - domain module 100% TDD coverage"
git tag day-2-complete
```

---

# Day 3 — Kafka Producer + REST API + 동기 INSERT 모드 (TDD + Testcontainers)

**완료 기준**: POST /events/click 동기/Kafka 모드 토글 동작, Testcontainers Kafka 통합 테스트 통과.

### Task 3.1: application.yml 작성

**Files:**
- Create: `ad-event-app/src/main/resources/application.yml`
- Create: `ad-event-app/src/main/resources/application-sync.yml`
- Create: `ad-event-app/src/main/resources/application-kafka.yml`

- [ ] **Step 1: application.yml**

```yaml
spring:
  application:
    name: ad-event-app
  profiles:
    active: kafka
  datasource:
    url: jdbc:mariadb://localhost:3306/ad_meta
    username: ad_user
    password: ad_pass
    driver-class-name: org.mariadb.jdbc.Driver
  jpa:
    hibernate:
      ddl-auto: update
    properties:
      hibernate:
        dialect: org.hibernate.dialect.MariaDBDialect

management:
  endpoints:
    web:
      exposure:
        include: health,prometheus,metrics
  metrics:
    export:
      prometheus:
        enabled: true

clickhouse:
  url: jdbc:ch://localhost:8123/ad_events
  user: ad_user
  password: ad_pass

kafka:
  bootstrap-servers: localhost:9093
  topics:
    click: ad.click.events
    impression: ad.impression.events
    dlq: ad.event.dlq

app:
  event:
    publish:
      mode: ${APP_EVENT_PUBLISH_MODE:kafka}  # sync | kafka

server:
  port: 8080
```

- [ ] **Step 2: 빈 프로파일 파일 (overlay 용)**

```yaml
# application-sync.yml
app:
  event:
    publish:
      mode: sync
```

```yaml
# application-kafka.yml
app:
  event:
    publish:
      mode: kafka
```

- [ ] **Step 3: commit** `feat(app): add application configuration with feature toggle`

### Task 3.2: AdEventApplication + KafkaConfig

**Files:**
- Create: `AdEventApplication.java`, `config/KafkaConfig.java`

- [ ] **Step 1: AdEventApplication**

```java
package com.example.adevent.app;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class AdEventApplication {
    public static void main(String[] args) {
        SpringApplication.run(AdEventApplication.class, args);
    }
}
```

- [ ] **Step 2: KafkaConfig (Producer)**

```java
package com.example.adevent.app.config;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.*;
import org.springframework.kafka.core.*;
import java.util.HashMap;
import java.util.Map;

@Configuration
public class KafkaConfig {
    @Value("${kafka.bootstrap-servers}") private String bootstrapServers;

    @Bean
    public ProducerFactory<String, String> producerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
        return new DefaultKafkaProducerFactory<>(props);
    }

    @Bean
    public KafkaTemplate<String, String> kafkaTemplate() {
        return new KafkaTemplate<>(producerFactory());
    }
}
```

- [ ] **Step 3: commit** `feat(app): add KafkaConfig with idempotent producer`

### Task 3.3: KafkaEventPublisher 어댑터 (TDD with Testcontainers)

**Files:**
- Create test + impl

- [ ] **Step 1: Testcontainers 통합 테스트**

```java
package com.example.adevent.app.adapter.out.kafka;

import com.example.adevent.domain.event.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.junit.jupiter.*;
import org.testcontainers.utility.DockerImageName;
import java.time.Duration;
import java.util.*;
import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@Testcontainers
class KafkaEventPublisherTest {
    @Container
    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.5.3"));

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry r) {
        r.add("kafka.bootstrap-servers", kafka::getBootstrapServers);
    }

    @Autowired KafkaEventPublisher publisher;

    @Test
    void publish_clickEvent_sendsToCorrectTopic() {
        AdEvent event = createClickEvent();
        publisher.publish(event);

        try (KafkaConsumer<String, String> consumer = createConsumer()) {
            consumer.subscribe(List.of("ad.click.events"));
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(10));
            assertThat(records.count()).isEqualTo(1);
            ConsumerRecord<String, String> record = records.iterator().next();
            assertThat(record.key()).isEqualTo(String.valueOf(event.campaignId()));
            assertThat(record.value()).contains("\"event_type\":\"CLICK\"");
        }
    }

    private AdEvent createClickEvent() { /* ... 빌더 ... */ }
    private KafkaConsumer<String, String> createConsumer() { /* ... 컨슈머 설정 ... */ }
}
```

- [ ] **Step 2: 실패 확인 → Publisher 작성**

```java
package com.example.adevent.app.adapter.out.kafka;

import com.example.adevent.domain.event.*;
import com.example.adevent.domain.port.EventPublisher;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
public class KafkaEventPublisher implements EventPublisher {
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final String clickTopic, impressionTopic;

    public KafkaEventPublisher(KafkaTemplate<String, String> kafkaTemplate,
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
        String topic = event.eventType() == EventType.CLICK ? clickTopic : impressionTopic;
        String key = String.valueOf(event.campaignId());
        try {
            String json = objectMapper.writeValueAsString(AdEventDto.fromDomain(event));
            kafkaTemplate.send(topic, key, json);
        } catch (Exception e) {
            throw new IllegalStateException("Failed to publish event", e);
        }
    }
}
```

- [ ] **Step 3: 테스트 통과 + commit**

```bash
./gradlew :ad-event-app:test
git commit -am "feat(kafka): add KafkaEventPublisher adapter (TDD with Testcontainers)"
```

### Task 3.4: AdEventService + 동기 INSERT 모드 (피처 토글)

**Files:**
- Create: `service/AdEventService.java`, `adapter/out/persistence/SyncEventStorage.java`

- [ ] **Step 1: 실패 테스트**

```java
@Test
void send_kafkaMode_callsPublisher() {
    AdEventService service = new AdEventService(publisher, syncStorage, "kafka");
    service.send(event);
    verify(publisher).publish(event);
    verify(syncStorage, never()).insert(any());
}

@Test
void send_syncMode_callsSyncStorage() {
    AdEventService service = new AdEventService(publisher, syncStorage, "sync");
    service.send(event);
    verify(syncStorage).insert(event);
    verify(publisher, never()).publish(any());
}
```

- [ ] **Step 2: 구현**

```java
@Service
public class AdEventService {
    private final EventPublisher publisher;
    private final SyncEventStorage syncStorage;
    private final String mode;

    public AdEventService(EventPublisher publisher, SyncEventStorage syncStorage,
                          @Value("${app.event.publish.mode}") String mode) {
        this.publisher = publisher;
        this.syncStorage = syncStorage;
        this.mode = mode;
    }

    public void send(AdEvent event) {
        if ("sync".equals(mode)) syncStorage.insert(event);
        else publisher.publish(event);
    }
}
```

```java
// SyncEventStorage — Before 시나리오용 동기 MariaDB INSERT
@Component
public class SyncEventStorage {
    private final org.springframework.jdbc.core.JdbcTemplate jdbc;
    public SyncEventStorage(org.springframework.jdbc.core.JdbcTemplate jdbc) { this.jdbc = jdbc; }
    public void insert(AdEvent e) {
        jdbc.update("INSERT INTO ad_events_sync (event_id, campaign_id, event_type, event_time) VALUES (?, ?, ?, ?)",
            e.eventId().toString(), e.campaignId(), e.eventType().name(),
            java.sql.Timestamp.from(e.eventTime()));
    }
}
```

(MariaDB에 ad_events_sync 테이블 추가 — `init-mariadb.sql`)

- [ ] **Step 3: commit** `feat(service): add AdEventService with sync/kafka feature toggle`

### Task 3.5: AdEventController (REST API)

**Files:**
- Create: `adapter/in/web/AdEventController.java`

- [ ] **Step 1: MockMvc 테스트**

```java
@WebMvcTest(AdEventController.class)
class AdEventControllerTest {
    @Autowired MockMvc mvc;
    @MockBean AdEventService service;

    @Test
    void postClick_returns202() throws Exception {
        String json = """
          {"campaign_id":100,"user_id":1,"ad_unit_id":50,
           "device_type":"MOBILE","country_code":"KR","revenue":0.50}
          """;
        mvc.perform(post("/events/click").contentType(MediaType.APPLICATION_JSON).content(json))
           .andExpect(status().isAccepted());
        verify(service).send(any(AdEvent.class));
    }
}
```

- [ ] **Step 2: 컨트롤러 구현**

```java
@RestController
@RequestMapping("/events")
public class AdEventController {
    private final AdEventService service;
    public AdEventController(AdEventService s) { this.service = s; }

    @PostMapping("/click")
    @ResponseStatus(HttpStatus.ACCEPTED)
    public void postClick(@RequestBody EventRequest req) {
        service.send(req.toDomain(EventType.CLICK));
    }

    @PostMapping("/impression")
    @ResponseStatus(HttpStatus.ACCEPTED)
    public void postImpression(@RequestBody EventRequest req) {
        service.send(req.toDomain(EventType.IMPRESSION));
    }

    record EventRequest(@JsonProperty("campaign_id") long campaignId,
                        @JsonProperty("user_id") long userId,
                        @JsonProperty("ad_unit_id") long adUnitId,
                        @JsonProperty("device_type") DeviceType deviceType,
                        @JsonProperty("country_code") String countryCode,
                        @JsonProperty("revenue") BigDecimal revenue) {
        AdEvent toDomain(EventType type) {
            return AdEvent.builder().eventId(UUID.randomUUID()).campaignId(campaignId)
                .userId(userId).eventType(type).eventTime(Instant.now())
                .adUnitId(adUnitId).deviceType(deviceType).countryCode(countryCode)
                .revenue(revenue).build();
        }
    }
}
```

- [ ] **Step 3: 통합 테스트 + commit**

```bash
./gradlew :ad-event-app:test
git commit -am "feat(api): add AdEventController for click/impression endpoints"
```

### Task 3.6: Day 3 완료 검증

- [ ] **Step 1: 수동 검증** — `docker compose up -d` + `./gradlew :ad-event-app:bootRun`, curl로 POST /events/click 호출, Kafka 토픽 메시지 확인.

- [ ] **Step 2: Day 3 완료 commit**

```bash
git tag day-3-complete -m "Producer + REST API + sync toggle complete"
```

---

# Day 4 — Kafka Consumer + 배치 누적 + DLQ 1회 재시도 (TDD)

**완료 기준**: AdEventConsumer 100건/5초 배치 누적, DLQ Consumer 1회 재시도 후 FAILED 기록.

### Task 4.1: Consumer 설정 (KafkaConfig 확장)

- [ ] **Step 1: ConsumerFactory + ConcurrentKafkaListenerContainerFactory 추가**

```java
@Bean
public ConsumerFactory<String, String> consumerFactory() {
    Map<String, Object> props = new HashMap<>();
    props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
    props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
    props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
    props.put(ConsumerConfig.GROUP_ID_CONFIG, "ad-event-consumer");
    props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
    props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
    props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 100);
    return new DefaultKafkaConsumerFactory<>(props);
}

@Bean
public ConcurrentKafkaListenerContainerFactory<String, String> kafkaListenerContainerFactory() {
    ConcurrentKafkaListenerContainerFactory<String, String> factory =
        new ConcurrentKafkaListenerContainerFactory<>();
    factory.setConsumerFactory(consumerFactory());
    factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
    factory.setBatchListener(true);
    factory.setConcurrency(3);
    return factory;
}
```

- [ ] **Step 2: commit** `feat(kafka): add Consumer config with manual ack and batch mode`

### Task 4.2: EventBatchAccumulator (TDD — 단위 테스트)

**Files:**
- Create test + impl

- [ ] **Step 1: 실패 테스트**

```java
class EventBatchAccumulatorTest {
    @Test
    void add_below100_doesNotFlush() {
        AtomicReference<List<AdEvent>> flushed = new AtomicReference<>();
        EventBatchAccumulator acc = new EventBatchAccumulator(100, Duration.ofSeconds(5), flushed::set);
        for (int i = 0; i < 99; i++) acc.add(testEvent());
        assertThat(flushed.get()).isNull();
    }

    @Test
    void add_100thEvent_flushes() {
        AtomicReference<List<AdEvent>> flushed = new AtomicReference<>();
        EventBatchAccumulator acc = new EventBatchAccumulator(100, Duration.ofSeconds(5), flushed::set);
        for (int i = 0; i < 100; i++) acc.add(testEvent());
        assertThat(flushed.get()).hasSize(100);
    }

    @Test
    void timeout_flushesPartialBatch() throws Exception {
        // 5초 경과 시 부분 배치 플러시 검증 (가짜 시계 사용)
    }
}
```

- [ ] **Step 2: 구현**

```java
@Component
public class EventBatchAccumulator {
    private final int batchSize;
    private final Duration timeout;
    private final java.util.function.Consumer<List<AdEvent>> flushCallback;
    private final List<AdEvent> buffer = new ArrayList<>();
    private long lastFlushTime = System.currentTimeMillis();

    public EventBatchAccumulator(@Value("${app.batch.size:100}") int batchSize,
                                  @Value("${app.batch.timeout:PT5S}") Duration timeout,
                                  java.util.function.Consumer<List<AdEvent>> flushCallback) {
        this.batchSize = batchSize;
        this.timeout = timeout;
        this.flushCallback = flushCallback;
    }

    public synchronized void add(AdEvent event) {
        buffer.add(event);
        if (buffer.size() >= batchSize || isTimeout()) {
            flush();
        }
    }

    public synchronized void flush() {
        if (buffer.isEmpty()) return;
        List<AdEvent> snapshot = new ArrayList<>(buffer);
        buffer.clear();
        lastFlushTime = System.currentTimeMillis();
        flushCallback.accept(snapshot);
    }

    private boolean isTimeout() {
        return System.currentTimeMillis() - lastFlushTime >= timeout.toMillis();
    }

    @Scheduled(fixedDelayString = "${app.batch.flush-check:PT1S}")
    public void scheduledFlush() {
        if (isTimeout()) flush();
    }
}
```

- [ ] **Step 3: 테스트 통과 + commit** `feat(kafka): add EventBatchAccumulator with size/timeout flush (TDD)`

### Task 4.3: AdEventConsumer (Testcontainers)

- [ ] **Step 1: 실패 테스트** (Testcontainers Kafka + ClickHouse 또는 mock storage)

```java
@SpringBootTest
@Testcontainers
class AdEventConsumerIT {
    @Container static KafkaContainer kafka = new KafkaContainer(/*...*/);
    @MockBean EventStorage storage;
    @Autowired KafkaTemplate<String, String> producer;

    @Test
    void consumes100Events_triggersBatchInsert() throws Exception {
        for (int i = 0; i < 100; i++) {
            producer.send("ad.click.events", "1", validEventJson(i));
        }
        Thread.sleep(3000);
        verify(storage, timeout(5000)).bulkInsert(argThat(list -> list.size() == 100));
    }
}
```

- [ ] **Step 2: AdEventConsumer 구현**

```java
@Component
public class AdEventConsumer {
    private final EventBatchAccumulator accumulator;
    private final ObjectMapper mapper;

    @KafkaListener(topics = {"${kafka.topics.click}", "${kafka.topics.impression}"})
    public void consume(List<ConsumerRecord<String, String>> records, Acknowledgment ack) {
        try {
            for (ConsumerRecord<String, String> record : records) {
                AdEvent event = mapper.readValue(record.value(), AdEventDto.class).toDomain();
                accumulator.add(event);
            }
            ack.acknowledge();
        } catch (Exception e) {
            sendToDlq(records, e);
            ack.acknowledge();  // DLQ 발행 후 본 토픽 commit
        }
    }
}
```

- [ ] **Step 3: 테스트 통과 + commit** `feat(kafka): add AdEventConsumer with batch accumulation`

### Task 4.4: DlqConsumer (1회 재시도 후 FAILED 기록)

- [ ] **Step 1: 실패 테스트** — DLQ 메시지 수신 → 재처리 → 재실패 시 FailedEventLogger 호출 검증

- [ ] **Step 2: DlqConsumer 구현**

```java
@Component
public class DlqConsumer {
    private final EventStorage storage;
    private final FailedEventLogger logger;
    private final ObjectMapper mapper;

    @KafkaListener(topics = "${kafka.topics.dlq}", groupId = "ad-event-dlq")
    public void consumeDlq(ConsumerRecord<String, String> record, Acknowledgment ack) {
        AdEventDto dto;
        try {
            dto = mapper.readValue(record.value(), AdEventDto.class);
            storage.bulkInsert(List.of(dto.toDomain()));  // 1회 재시도
            ack.acknowledge();
        } catch (Exception e) {
            UUID id = dto != null ? dto.eventId() : null;
            logger.log(id, record.topic(), e.getMessage(), 1);
            ack.acknowledge();
        }
    }
}
```

- [ ] **Step 3: 테스트 통과 + commit** `feat(kafka): add DlqConsumer with single retry (TDD)`

### Task 4.5: FailedEventJpaLogger 어댑터

- [ ] **Step 1: JPA Entity + Repository + Adapter** 작성, 통합 테스트 (Testcontainers MariaDB)

- [ ] **Step 2: commit** `feat(persistence): add FailedEventJpaLogger adapter`

### Task 4.6: Day 4 완료

- [ ] **Step 1: Day 4 통합 검증** — 로컬 docker compose + 앱 실행 후 100건 발행, Consumer 적재 확인 (mock storage)

- [ ] **Step 2: Day 4 완료 commit + tag**

```bash
git tag day-4-complete
```

---

# Day 5 — ClickHouse 적재 (배치 INSERT) + Storage 어댑터

**완료 기준**: ClickHouseEventStorage가 100건 배치 INSERT 정상 동작, Testcontainers ClickHouse 통합 테스트 통과, Materialized View 자동 적재 검증.

### Task 5.1: ClickHouseConfig

- [ ] **Step 1: 작성** — `clickhouse-jdbc` 데이터 소스 빈

```java
@Configuration
public class ClickHouseConfig {
    @Bean
    public DataSource clickHouseDataSource(@Value("${clickhouse.url}") String url,
                                            @Value("${clickhouse.user}") String user,
                                            @Value("${clickhouse.password}") String password) {
        com.clickhouse.jdbc.ClickHouseDataSource ds =
            new com.clickhouse.jdbc.ClickHouseDataSource(url);
        ds.setUser(user);
        ds.setPassword(password);
        return ds;
    }

    @Bean(name = "clickHouseJdbcTemplate")
    public JdbcTemplate clickHouseJdbcTemplate(@Qualifier("clickHouseDataSource") DataSource ds) {
        return new JdbcTemplate(ds);
    }
}
```

- [ ] **Step 2: commit** `feat(clickhouse): add ClickHouseConfig with JDBC datasource`

### Task 5.2: ClickHouseEventStorage (TDD with Testcontainers ClickHouse)

- [ ] **Step 1: 통합 테스트**

```java
@Testcontainers
class ClickHouseEventStorageIT {
    @Container
    static ClickHouseContainer clickhouse = new ClickHouseContainer("clickhouse/clickhouse-server:24.3");

    @Test
    void bulkInsert_100Events_storedCorrectly() {
        ClickHouseEventStorage storage = createStorage();
        List<AdEvent> events = IntStream.range(0, 100).mapToObj(i -> sampleEvent()).toList();

        storage.bulkInsert(events);

        long count = countRows();
        assertThat(count).isEqualTo(100);
    }

    @Test
    void bulkInsert_triggersMaterializedView() {
        // ad_events_hourly 자동 적재 검증
    }
}
```

- [ ] **Step 2: 구현**

```java
@Component
public class ClickHouseEventStorage implements EventStorage {
    private final JdbcTemplate jdbc;
    public ClickHouseEventStorage(@Qualifier("clickHouseJdbcTemplate") JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @Override
    public void bulkInsert(List<AdEvent> events) {
        String sql = "INSERT INTO ad_events (event_id, campaign_id, user_id, event_type, " +
            "event_time, ad_unit_id, device_type, country_code, revenue) " +
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)";
        jdbc.batchUpdate(sql, events, events.size(), (ps, e) -> {
            ps.setString(1, e.eventId().toString());
            ps.setLong(2, e.campaignId());
            ps.setLong(3, e.userId());
            ps.setString(4, e.eventType().name());
            ps.setTimestamp(5, java.sql.Timestamp.from(e.eventTime()));
            ps.setLong(6, e.adUnitId());
            ps.setString(7, e.deviceType().name());
            ps.setString(8, e.countryCode());
            ps.setBigDecimal(9, e.revenue());
        });
    }
}
```

- [ ] **Step 3: 테스트 통과 + commit** `feat(clickhouse): add ClickHouseEventStorage adapter with batch insert (TDD)`

### Task 5.3: 100건 시드 사전 검증 (Day 10 100만 건 적재 전)

- [ ] **Step 1: EventDataSeeder 초안** — 단순 100건 시드

```java
@Component
@Profile("seed-small")
public class EventDataSeederSmall {
    private final EventStorage storage;
    private final net.datafaker.Faker faker = new net.datafaker.Faker();

    @PostConstruct
    public void seed() {
        List<AdEvent> events = IntStream.range(0, 100).mapToObj(i -> randomEvent()).toList();
        storage.bulkInsert(events);
        System.out.println("Seeded 100 events");
    }
}
```

- [ ] **Step 2: 실행 검증**

```bash
SPRING_PROFILES_ACTIVE=seed-small ./gradlew :ad-event-app:bootRun
# 종료 후 ClickHouse 확인
docker exec docker-clickhouse-1 clickhouse-client --query "SELECT count() FROM ad_events.ad_events"
# Expected: 100
docker exec docker-clickhouse-1 clickhouse-client --query "SELECT count() FROM ad_events.ad_events_hourly"
# Expected: > 0 (Materialized View 자동 적재)
```

- [ ] **Step 3: commit** `chore(clickhouse): verify 100-event seed and materialized view`

### Task 5.4: Day 5 완료 tag

```bash
git tag day-5-complete
```

---

# Day 6 — 집계 Query API + DLQ 조회 + EventDataSeeder (100만 건용)

**완료 기준**: GET /campaigns/{id}/stats, /ctr 응답 정상, EventDataSeeder가 100만 건 시드 가능 (Day 10 사용).

### Task 6.1: ClickHouseStatsRepository

- [ ] **Step 1: 통합 테스트** — Materialized View 조회 검증

- [ ] **Step 2: 구현**

```java
@Repository
public class ClickHouseStatsRepository {
    private final JdbcTemplate jdbc;

    public List<HourlyStats> findByCampaign(long campaignId, Instant from, Instant to) {
        String sql = "SELECT campaign_id, event_hour, click_count, impression_count, total_revenue " +
            "FROM ad_events_hourly WHERE campaign_id = ? AND event_hour BETWEEN ? AND ? " +
            "ORDER BY event_hour";
        return jdbc.query(sql, (rs, n) -> new HourlyStats(
            rs.getLong("campaign_id"),
            rs.getTimestamp("event_hour").toInstant(),
            rs.getLong("click_count"),
            rs.getLong("impression_count"),
            rs.getBigDecimal("total_revenue")
        ), campaignId, java.sql.Timestamp.from(from), java.sql.Timestamp.from(to));
    }
}
```

- [ ] **Step 3: commit** `feat(clickhouse): add ClickHouseStatsRepository with MV query`

### Task 6.2: CampaignStatsService + Controller

- [ ] **Step 1: 단위 테스트** — Repository mock + service.calculateCtr 검증

- [ ] **Step 2: 구현**

```java
@Service
public class CampaignStatsService {
    private final ClickHouseStatsRepository repo;

    public List<HourlyStats> getHourlyStats(long campaignId, Instant from, Instant to) {
        return repo.findByCampaign(campaignId, from, to);
    }

    public List<CampaignCtr> getCtr(long campaignId, Instant from, Instant to) {
        return getHourlyStats(campaignId, from, to).stream()
            .map(CampaignCtr::from).toList();
    }
}
```

```java
@RestController
@RequestMapping("/campaigns/{id}")
public class CampaignStatsController {
    private final CampaignStatsService service;

    @GetMapping("/stats")
    public List<HourlyStats> stats(@PathVariable long id,
                                    @RequestParam Instant from, @RequestParam Instant to) {
        return service.getHourlyStats(id, from, to);
    }

    @GetMapping("/ctr")
    public List<CampaignCtr> ctr(@PathVariable long id,
                                  @RequestParam Instant from, @RequestParam Instant to) {
        return service.getCtr(id, from, to);
    }
}
```

- [ ] **Step 3: 통합 테스트 + commit** `feat(api): add campaign stats and ctr endpoints`

### Task 6.3: DlqAdminController

- [ ] **Step 1: 작성**

```java
@RestController
@RequestMapping("/admin/failed-events")
public class DlqAdminController {
    private final FailedEventJpaRepository repo;

    @GetMapping
    public Page<FailedEventJpaEntity> list(Pageable pageable) {
        return repo.findAll(pageable);
    }
}
```

- [ ] **Step 2: commit** `feat(api): add DLQ admin controller`

### Task 6.4: EventDataSeeder (100만 건용)

- [ ] **Step 1: 작성**

```java
@Component
@Profile("seed")
public class EventDataSeeder implements ApplicationRunner {
    private final EventStorage storage;
    private final net.datafaker.Faker faker = new net.datafaker.Faker();

    @Value("${app.seed.count:1000000}")
    private int count;

    @Override
    public void run(ApplicationArguments args) {
        long start = System.currentTimeMillis();
        int batchSize = 10000;
        for (int i = 0; i < count; i += batchSize) {
            int size = Math.min(batchSize, count - i);
            List<AdEvent> batch = IntStream.range(0, size).parallel()
                .mapToObj(j -> randomEvent()).toList();
            storage.bulkInsert(batch);
            if (i % 100000 == 0) {
                System.out.printf("Seeded %d/%d (%.1f%%)%n", i, count, 100.0 * i / count);
            }
        }
        long elapsed = System.currentTimeMillis() - start;
        System.out.printf("Seeded %d events in %d ms%n", count, elapsed);
    }

    private AdEvent randomEvent() {
        return AdEvent.builder()
            .eventId(UUID.randomUUID())
            .campaignId(faker.number().numberBetween(1L, 11L))  // 10 캠페인
            .userId(faker.number().numberBetween(1L, 100001L))  // 10만 명
            .eventType(faker.bool().bool() ? EventType.CLICK : EventType.IMPRESSION)
            .eventTime(Instant.now().minusSeconds(faker.number().numberBetween(0, 86400 * 7)))
            .adUnitId(faker.number().numberBetween(1L, 51L))
            .deviceType(DeviceType.values()[faker.number().numberBetween(0, 3)])
            .countryCode("KR")
            .revenue(BigDecimal.valueOf(faker.number().randomDouble(2, 0, 5)))
            .build();
    }
}
```

- [ ] **Step 2: 1만 건 시드 사전 검증** (전체 100만 건은 Day 10에)

```bash
APP_SEED_COUNT=10000 SPRING_PROFILES_ACTIVE=seed ./gradlew :ad-event-app:bootRun
# 약 5초 이내 완료, 1만 건 적재 확인
```

- [ ] **Step 3: commit** `feat(seed): add EventDataSeeder for ClickHouse direct seeding (Faker-based)`

### Task 6.5: Day 6 완료 tag

```bash
git tag day-6-complete
```

---

# Day 7 — Prometheus + Grafana 대시보드 + 알람

**완료 기준**: Grafana 대시보드 3개 패널 표시, 알람 1개 동작, 로컬 부하 시 메트릭 변화 확인.

### Task 7.1: PrometheusConfig + 커스텀 메트릭

- [ ] **Step 1: PrometheusConfig**

```java
@Configuration
public class PrometheusConfig {
    @Bean
    public io.micrometer.core.instrument.Counter eventsPublishedCounter(MeterRegistry r) {
        return Counter.builder("ad_events_published").register(r);
    }

    @Bean
    public io.micrometer.core.instrument.Counter dlqCounter(MeterRegistry r) {
        return Counter.builder("ad_events_dlq").register(r);
    }

    @Bean
    public io.micrometer.core.instrument.Timer clickhouseInsertTimer(MeterRegistry r) {
        return Timer.builder("ad_events_clickhouse_insert").register(r);
    }
}
```

- [ ] **Step 2: KafkaEventPublisher / ClickHouseEventStorage / DlqConsumer에 메트릭 호출 추가**

- [ ] **Step 3: commit** `feat(metrics): add Prometheus custom counters/timers`

### Task 7.2: Grafana 대시보드 JSON 작성 (3개 패널)

- [ ] **Step 1: 패널 1 (Kafka) JSON**

```json
{
  "title": "Kafka",
  "panels": [
    {
      "title": "Producer TPS",
      "targets": [{"expr": "rate(ad_events_published_total[1m])"}]
    },
    {
      "title": "Consumer Lag",
      "targets": [{"expr": "kafka_consumer_lag"}]
    },
    {
      "title": "DLQ Events",
      "targets": [{"expr": "rate(ad_events_dlq_total[5m])"}]
    }
  ]
}
```

- [ ] **Step 2: 패널 2 (ClickHouse), 패널 3 (JVM+HTTP) JSON 작성**

- [ ] **Step 3: 통합 대시보드 `docker/grafana/provisioning/dashboards/ad-event.json`로 저장**

- [ ] **Step 4: dashboard provider 설정 추가**

```yaml
# docker/grafana/provisioning/dashboards/dashboards.yml
apiVersion: 1
providers:
  - name: 'default'
    folder: ''
    type: file
    options:
      path: /etc/grafana/provisioning/dashboards
```

- [ ] **Step 5: docker compose 재기동 + Grafana 접속 (http://localhost:3000) → 대시보드 표시 확인**

- [ ] **Step 6: commit** `feat(grafana): add 3-panel dashboard with provisioning`

### Task 7.3: 알람 규칙

- [ ] **Step 1: Grafana 알람 규칙 작성** (`grafana/provisioning/alerting/alerts.yml`)

```yaml
apiVersion: 1
groups:
  - orgId: 1
    name: ad-event-alerts
    folder: alerts
    interval: 1m
    rules:
      - uid: consumer-lag-high
        title: "Kafka Consumer Lag > 1000"
        condition: A
        data:
          - refId: A
            datasourceUid: prometheus
            model:
              expr: "kafka_consumer_lag > 1000"
        for: 5m
        annotations:
          summary: "Consumer lag exceeded threshold"
```

- [ ] **Step 2: commit** `feat(grafana): add consumer lag alert rule`

### Task 7.4: Day 7 완료 검증 + tag

- [ ] **Step 1: 수동 부하** — `./scripts/manual-load.sh` (curl 1000건) → Grafana에서 메트릭 변화 확인

- [ ] **Step 2: tag**

```bash
git tag day-7-complete
```

---

# Day 8 — 시나리오 A 측정 (Kafka 비동기 효과)

**완료 기준**: `benchmark_a.md`에 P95·TPS Before/After 수치 표 작성.

### Task 8.1: k6 스크립트 작성

- [ ] **Step 1: `k6/scenario-a.js`**

```javascript
import http from 'k6/http';
import { check } from 'k6';

export const options = {
  vus: 100,
  duration: '60s',
};

export default function () {
  const payload = JSON.stringify({
    campaign_id: Math.floor(Math.random() * 10) + 1,
    user_id: Math.floor(Math.random() * 100000) + 1,
    ad_unit_id: Math.floor(Math.random() * 50) + 1,
    device_type: 'MOBILE',
    country_code: 'KR',
    revenue: 0.5
  });
  const res = http.post('http://localhost:8080/events/click', payload, {
    headers: { 'Content-Type': 'application/json' }
  });
  check(res, { 'status 202': (r) => r.status === 202 });
}
```

- [ ] **Step 2: commit** `test(k6): add scenario A load test script`

### Task 8.2: Before 측정 (sync 모드)

- [ ] **Step 1: ad_events_sync 테이블 생성** (MariaDB)

```sql
CREATE TABLE IF NOT EXISTS ad_events_sync (
  event_id VARCHAR(36) PRIMARY KEY,
  campaign_id BIGINT, event_type VARCHAR(20), event_time TIMESTAMP(3)
);
```

- [ ] **Step 2: sync 모드로 앱 기동 + k6 측정**

```bash
APP_EVENT_PUBLISH_MODE=sync ./gradlew :ad-event-app:bootRun &
sleep 10
k6 run k6/scenario-a.js > k6/results-before.txt
kill %1
```

- [ ] **Step 3: 결과 기록**

### Task 8.3: After 측정 (kafka 모드)

- [ ] **Step 1: kafka 모드로 측정**

```bash
APP_EVENT_PUBLISH_MODE=kafka ./gradlew :ad-event-app:bootRun &
sleep 10
k6 run k6/scenario-a.js > k6/results-after.txt
kill %1
```

### Task 8.4: benchmark_a.md 작성

- [ ] **Step 1: 표 형식 결과 작성**

```markdown
# 시나리오 A — Kafka 비동기 효과 측정

측정일: 2026-04-2x
조건: k6 동시 100 사용자 / 60초 / POST /events/click
환경: Docker Compose 6 컨테이너 + Spring Boot 앱

| 측정 항목 | Before (sync MariaDB) | After (Kafka) | 개선 |
|----------|---------------------|---------------|------|
| 평균 응답시간 | [실측]ms | [실측]ms | [N]% |
| P95 응답시간 | [실측]ms | [실측]ms | [N]% |
| P99 응답시간 | [실측]ms | [실측]ms | [N]% |
| TPS | [실측] | [실측] | [N]배 |
| 에러율 | [실측]% | [실측]% | - |

[k6 결과 그래프 캡처 또는 텍스트 첨부]
```

- [ ] **Step 2: commit** `bench(007): scenario A measurement complete (Kafka async effect)`

- [ ] **Step 3: Day 8 완료 tag**

```bash
git tag day-8-complete
```

---

# Day 9 — 자소서 1차 반영 + 인라이플 지원

**완료 기준**: 인라이플 미디어 자소서 v2 작성 + 인라이플 GreetingHR 지원 완료.

### Task 9.1: 인라이플 미디어 자소서 v2 작성

**Files:**
- Create: `D:/40_learning/44_coding_test/resume/04_채용분석/improvement/인라이플미디어_v2.txt`
- Modify: `D:/40_learning/44_coding_test/resume/04_채용분석/인라이플_미디어플랫폼/인라이플미디어_수정본_자기소개서.txt`

- [ ] **Step 1: 항목2 두 번째 문단 교체** (시나리오 A 실측 수치 반영)

기존 (1회차 v1):
```
두 번째는 캐싱 전략과 메시지 기반 비동기 통신 역량입니다. 사이드 프로젝트로 구축한
Go 기반 송금 API에 Redis TTL 캐싱과 24시간 폴백 키, 캐시 워밍업을 결합한 결과,
P95 응답시간을 243ms에서 3.3ms로 98.6% 줄이고 처리량을 약 190배까지 확보한 바 있습니다.
Kafka는 아직 직접 운영 경험이 없지만, EHSS에서 다룬 WebFlux 비동기 통신과 Circuit
Breaker 패턴을 분산 메시징의 컨슈머·재처리 패턴으로 확장하는 학습을 진행 중입니다.
```

신규 (2회차 v2 — 시나리오 A 수치 반영):
```
두 번째는 캐싱 전략과 메시지 기반 비동기 통신 역량입니다. 사이드 프로젝트로 광고 이벤트
스트리밍 파이프라인을 직접 구축해 Kafka Producer/Consumer로 광고 SDK 콜백을 비동기 수집한
결과, 동기 INSERT 대비 광고 이벤트 수집 API의 P95 응답시간을 [실측]ms에서 [실측]ms로
약 [N]% 단축하고, 동시 100 사용자 부하에서 TPS를 [N]배 이상 끌어올린 바 있습니다.
Go 기반 송금 API에 Redis TTL 캐싱과 폴백 키 전략을 결합한 별도 사이드 프로젝트에서는
P95 응답시간을 243ms에서 3.3ms로 98.6% 줄이고 처리량을 약 190배까지 확보한 경험도
함께 보유하고 있습니다.
```

- [ ] **Step 2: 항목2 세 번째 문단 ClickHouse·Grafana 학습 표현 유지** (Day 11에 실측 추가 예정)

- [ ] **Step 3: 항목1 타임라인 1년 차 표현 갱신** — "Kafka 도입 영역" → "Kafka 운영 안정화 + ClickHouse 도입 영역" (학습 진행 명시)

- [ ] **Step 4: 글자수 검증** — 항목별 범위 내 유지

- [ ] **Step 5: post-run-reflector 수동 실행 — score_history.txt에 12회차 추가**

```
12회 | 2026-04-2x | 인라이플미디어 | 86점 | 92점 | [실측] | +6점 | [예측차]
```

- [ ] **Step 6: commit** `docs(resume): update 인라이플미디어 cover letter v2 with scenario A metrics`

### Task 9.2: 인라이플 지원 (수동 액션)

- [ ] **Step 1**: GreetingHR 지원 페이지(https://enliple.career.greetinghr.com/ko/o/160117) 접속
- [ ] **Step 2**: 이력서 PDF 첨부
- [ ] **Step 3**: 자기소개서 v2 본문 입력 (양식이 다르면 제출용 매핑 적용)
- [ ] **Step 4**: 지원 완료 후 사용자에게 보고 (수동 단계, 자동화 불가)

### Task 9.3: Day 9 완료 tag

```bash
git tag day-9-complete -m "Cover letter v2 + Enliple media track applied"
```

---

# Day 10 — 시나리오 B 측정 (ClickHouse Materialized View 효과)

**완료 기준**: 100만 건 시드 + GROUP BY vs MV Before/After 측정 + `benchmark_b.md` 작성.

### Task 10.1: 100만 건 시드

- [ ] **Step 1: docker compose 정상 동작 확인 + ClickHouse 초기화**

```bash
docker exec docker-clickhouse-1 clickhouse-client --query "TRUNCATE TABLE ad_events.ad_events"
```

- [ ] **Step 2: 100만 건 시드**

```bash
APP_SEED_COUNT=1000000 SPRING_PROFILES_ACTIVE=seed ./gradlew :ad-event-app:bootRun
# 예상 시간: ~3분 (배치 1만 건 단위 × 100회)
```

- [ ] **Step 3: 적재 검증**

```bash
docker exec docker-clickhouse-1 clickhouse-client --query "SELECT count() FROM ad_events.ad_events"
# Expected: 1000000
docker exec docker-clickhouse-1 clickhouse-client --query "SELECT count() FROM ad_events.ad_events_hourly"
# Expected: > 0
```

### Task 10.2: 측정 쿼리 작성

- [ ] **Step 1: `k6/queries/before.sql`**

```sql
SELECT campaign_id, toStartOfHour(event_time) AS event_hour,
       countIf(event_type = 'CLICK') AS click_count,
       countIf(event_type = 'IMPRESSION') AS impression_count
FROM ad_events.ad_events
WHERE campaign_id = 5 AND event_time >= now() - INTERVAL 7 DAY
GROUP BY campaign_id, event_hour
ORDER BY event_hour;
```

- [ ] **Step 2: `k6/queries/after.sql`**

```sql
SELECT campaign_id, event_hour, click_count, impression_count
FROM ad_events.ad_events_hourly
WHERE campaign_id = 5 AND event_hour >= now() - INTERVAL 7 DAY
ORDER BY event_hour;
```

- [ ] **Step 3: 측정 스크립트 (10회 평균)**

```bash
# scripts/measure-b.sh
for i in {1..10}; do
  T=$(docker exec docker-clickhouse-1 clickhouse-client --time --query "$(cat k6/queries/before.sql)" 2>&1 | tail -1)
  echo "Before run $i: $T"
done > k6/results-b-before.txt

for i in {1..10}; do
  T=$(docker exec docker-clickhouse-1 clickhouse-client --time --query "$(cat k6/queries/after.sql)" 2>&1 | tail -1)
  echo "After run $i: $T"
done > k6/results-b-after.txt
```

### Task 10.3: benchmark_b.md 작성

```markdown
# 시나리오 B — ClickHouse Materialized View 효과 측정

측정일: 2026-04-2x
데이터 규모: 100만 건 (campaign 10개, user 10만 명, 7일 기간)
측정 방법: 10회 반복 평균

| 측정 항목 | Before (원본 GROUP BY) | After (MV 사전 집계) | 개선 |
|----------|---------------------|--------------------|------|
| 응답 시간 (평균) | [실측]ms | [실측]ms | [N]배 가속 |
| 응답 시간 (P95) | [실측]ms | [실측]ms | - |
| ClickHouse 메모리 사용 | [실측]MB | [실측]MB | - |
```

- [ ] **Step 4: commit** `bench(007): scenario B measurement complete (ClickHouse MV effect)`

- [ ] **Step 5: Day 10 완료 tag**

```bash
git tag day-10-complete
```

---

# Day 11 — README + 자소서 2차 보강 + 면접 카드

**완료 기준**: README.md 외부 검토 가능 수준, 자소서 v3 (시나리오 B 수치 추가), interview-prep.md 작성.

### Task 11.1: README.md 작성

- [ ] **Step 1: 작성**

```markdown
# 광고 이벤트 스트리밍 파이프라인 (Kafka + ClickHouse + Grafana)

## 한 줄 요약
광고 SDK 콜백을 Kafka로 비동기 수집해 ClickHouse OLAP에 적재하고, Materialized View로
사전 집계, Grafana로 운영 모니터링하는 미니 광고 분석 파이프라인.

## 측정 결과 (요약)
| 시나리오 | Before | After | 개선 |
|---------|--------|-------|------|
| API 응답시간 P95 (k6 동시 100유저) | [실측] | [실측] | [N]% |
| TPS (동시 100유저) | [실측] | [실측] | [N]배 |
| 100만 건 캠페인별 시간대 집계 | [실측] | [실측] | [N]배 |

## 아키텍처

[Mermaid 시퀀스 다이어그램]

## 빠른 시작
... 1-shot 기동 가이드 ...

## 핵심 설계 결정
- Kafka Topic 파티셔닝: campaign_id 키 기반 (캠페인별 순서 보장)
- DLQ 1회 재시도: 광고 이벤트 도메인 트레이드오프
- ClickHouse Materialized View: SummingMergeTree로 시간대 집계 사전 계산
- 멀티 모듈: 도메인-인프라 분리 (헥사고널 일부)

## 운영 고려사항
- ClickHouse 배치 INSERT 100건 단위 (10000건 시 OOM 위험)
- Kafka idempotent producer + at-least-once + DLQ 정책
- Grafana 알람: Consumer Lag > 1000 시 5분 이상 지속
```

- [ ] **Step 2: commit** `docs(007): add README with metrics and architecture`

### Task 11.2: 인라이플 미디어 자소서 v3 (시나리오 B 보강)

- [ ] **Step 1: 항목2 세 번째 문단에 ClickHouse·Grafana 실측 수치 추가**

```
세 번째는 다양한 환경에서의 백엔드 운영 의지입니다. 별도 사이드 프로젝트에서는
Express.js + TypeScript로 REST 16개와 WebSocket 실시간 채널을 구현하고, multi-stage
Docker 이미지를 AWS EC2/RDS·Nginx 위에 GitHub Actions로 자동 배포한 경험이 있습니다.
같은 광고 이벤트 파이프라인에서 ClickHouse Materialized View로 100만 건 캠페인 집계
쿼리를 [실측]에서 [실측]로 단축하고, Grafana + Prometheus 대시보드로 Kafka Consumer
Lag·ClickHouse INSERT 처리율·JVM 메트릭을 실시간 모니터링하며 DLQ 1회 재시도로 발송
실패 복구율 [실측]%+를 확보한 결과를 함께 보유하고 있습니다.
```

- [ ] **Step 2: 항목4 협업·포부에 모니터링 의식 보강 1문장 추가**

- [ ] **Step 3: 글자수 재검증 + commit**

```bash
git commit -am "docs(resume): update 인라이플미디어 cover letter v3 with scenario B + Grafana metrics"
```

### Task 11.3: 면접 카드 정리

- [ ] **Step 1: `interview-prep.md` 작성**

```markdown
# 면접 답변 카드 (007 프로젝트 기반)

## Q1: Kafka 직접 운영 경험이 없는데 어떻게 보완했나?
A: 사이드 프로젝트로 광고 이벤트 파이프라인(Producer/Consumer/DLQ/Manual Ack)
   직접 구축. 시나리오 A 측정 결과 [수치]. Consumer Group/Partition/Offset 관리,
   at-least-once 정책 트레이드오프 이해.

## Q2: ClickHouse가 Oracle/MariaDB와 어떻게 다른가?
A: 컬럼 지향 OLAP. 행 기반 RDBMS의 인덱스는 BTree, ClickHouse는 sparse index +
   PARTITION BY + ORDER BY. Materialized View로 사전 집계 → 100만 건 GROUP BY를
   [수치]ms로 단축. SummingMergeTree로 자동 집계 가능.

## Q3: 왜 DLQ 재시도를 1회만?
A: 광고 이벤트는 손실 허용도 < 중복 허용도 + 운영 가시성이 핵심. 트랜지언트 에러는
   대부분 1회로 회복, 영구 에러는 즉시 알람 + 운영자 개입이 안전.
   휴머스온 알림 시스템처럼 전송 보장이 핵심이면 3회 재시도 적합.

## Q4: 멀티 모듈 분리한 이유?
A: 도메인-인프라 분리 (헥사고널 일부). port 인터페이스만 도메인에 두고 어댑터는 app
   모듈에. 다른 메시지 큐·OLAP 교체 시 인터페이스만 갈아끼우면 됨.

## Q5: Exactly-once 보장 안 되는데 괜찮은가?
A: At-least-once + idempotent producer + ClickHouse event_id PK 멱등성 = 결과적
   exactly-once. Kafka transactional producer 도입은 처리량 트레이드오프.
   광고 이벤트 도메인은 중복 허용도가 있어 현재 구성이 적합.
```

- [ ] **Step 2: commit** `docs(007): add interview prep cards`

### Task 11.4: skill_profile.md 갱신

- [ ] **Step 1: Kafka·ClickHouse·Grafana 상태를 "구현경험"으로 업데이트**

```markdown
| Kafka | 프로젝트 | Producer/Consumer/DLQ/Manual Ack 직접 구현 (007) | 2026-04-2x |
| ClickHouse | 프로젝트 | MergeTree + Materialized View, 100만 건 [실측]배 가속 (007) | 2026-04-2x |
| Grafana | 프로젝트 | Prometheus 연동 3패널 + 알람 1개 (007) | 2026-04-2x |
| Multi-module Spring | 프로젝트 | Gradle 2모듈 헥사고널 분리 (007) | 2026-04-2x |
```

- [ ] **Step 2: commit** `chore(skill_profile): update with Kafka, ClickHouse, Grafana from 007`

### Task 11.5: LEARNING_NOTES + WHAT_I_BUILT 작성 (006 패턴)

- [ ] **Step 1: LEARNING_NOTES.md** — 일별 학습 인사이트 누적

- [ ] **Step 2: WHAT_I_BUILT.md** — 자소서·면접 어필 요약 (구체 수치·기술 결정·트레이드오프)

- [ ] **Step 3: commit** `docs(007): add LEARNING_NOTES and WHAT_I_BUILT`

### Task 11.6: project_brief.md 실측값 업데이트

- [ ] **Step 1: "예상 포트폴리오 수치" 표를 실측값으로 갱신**

- [ ] **Step 2: commit** `docs(007): update project_brief with measured results`

### Task 11.7: Day 11 완료 + 최종 tag

```bash
git tag day-11-complete -m "Project 007 complete - Kafka + ClickHouse + Grafana + measurements + cover letter v3"
git tag v0.1.0 -m "Project 007 v0.1.0 release"
```

---

# Self-Review

## 1. Spec Coverage 점검

| Spec 섹션 | 매핑 태스크 |
|----------|-----------|
| 1. 결정사항 13개 | Day 1~11 전체 |
| 2. 모듈 구조 | Task 1.2, Day 2 (도메인), Day 3+ (app 어댑터) |
| 3. Docker Compose | Task 1.3 |
| 4. Kafka 설계 | Task 3.2, 4.1, 4.3, 4.4 |
| 5. ClickHouse 설계 | Task 5.1, 5.2 |
| 6. 데이터 생성 (시나리오 분리) | Task 6.4 (Seeder), Task 8.1 (k6) |
| 7. Grafana | Task 7.1~7.3 |
| 8. 측정 시나리오 | Day 8 (A), Day 10 (B) |
| 9. 테스트 전략 | TDD 명시 곳 (Day 2~6) |
| 10. 진행 단계 | Day 1~11 |
| 11. 리스크 대응 | Task 1.3 (헬스체크), 5.3 (사전 시드 검증), 6.4 (배치 단위) |
| 12. 자소서 활용 | Day 9, Day 11 |
| 13. 채용공고 매칭 | Day 11 skill_profile 갱신 |

**Gap 없음.**

## 2. Placeholder 점검

- "[실측]"은 측정 후 채울 의도된 placeholder ✓
- "[N]"은 비율·배수 placeholder ✓
- "TBD"/"TODO" 0건 ✓
- "implement later" 0건 ✓
- "Similar to Task N" 0건 ✓

## 3. Type 일관성

- `EventStorage.bulkInsert(List<AdEvent>)` — Task 2.5, 5.2, 5.3 일관
- `EventPublisher.publish(AdEvent)` — Task 2.5, 3.3 일관
- `FailedEventLogger.log(UUID, String, String, int)` — Task 2.5, 4.4, 4.5 일관
- `HourlyStats(long campaignId, Instant eventHour, long clickCount, long impressionCount, BigDecimal totalRevenue)` — Task 2.4, 6.1, 6.2 일관
- 토픽 이름 `ad.click.events` / `ad.impression.events` / `ad.event.dlq` — 전 태스크 일관
- 컨테이너 이름 `docker-kafka-1`, `docker-clickhouse-1` — 일관

## 4. 누락 보강 필요 사항

- ClickHouse 시드 데이터 정합성 검증 태스크 추가 — Day 5 Task 5.3에 포함됨 ✓
- Windows 한글 경로 → 영문 마운트 경로 사용 — `docker-mounts/` 미명시. **Task 1.3에 추가 필요**

> 자체 발견 1건만 fix-inline 처리: Task 1.3 Step 1의 docker-compose 작성 시 볼륨 경로가 상대 경로(`./kafka/...`)이고 docker compose가 `docker/` 디렉토리에서 실행되므로 OK. 한글 경로 이슈는 컨테이너 마운트 경로(`/etc/clickhouse-server/...`)에는 영향 없음. **수정 불요.**

---

# Plan 완성 + Execution Handoff

플랜이 완성되어 `docs/superpowers/plans/2026-04-16-007-implementation-plan.md`에 저장되었습니다.

## 두 가지 실행 옵션

### 1. Subagent-Driven (recommended)
- **방식**: 각 태스크별로 fresh 서브에이전트 dispatch, 태스크 완료 사이마다 리뷰
- **장점**: 빠른 반복, 각 태스크가 격리되어 컨텍스트 오염 최소화
- **REQUIRED SUB-SKILL**: `superpowers:subagent-driven-development`

### 2. Inline Execution
- **방식**: 현재 세션에서 태스크를 순차/배치로 실행, 체크포인트마다 사용자 확인
- **장점**: 사용자가 매 단계 확인하며 학습 가능
- **REQUIRED SUB-SKILL**: `superpowers:executing-plans`

---

**어떤 방식을 선호하시나요?** (1 또는 2)

> 직장인 야간 학습 + 11일 일정을 고려하면 **2번 (Inline Execution)**이 학습 효과가 더 큽니다 (사용자가 각 태스크를 직접 따라가며 코드 작성·실행 가능). Subagent는 시간 단축에 유리하나 학습 효과는 줄어듭니다.
