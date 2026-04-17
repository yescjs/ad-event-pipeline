# 007 광고 이벤트 스트리밍 파이프라인 — 설계 문서

날짜: 2026-04-16
프로젝트: 007 광고 이벤트 스트리밍 파이프라인 (Kafka + ClickHouse + Grafana)
목적: 인라이플 미디어/대용량 데이터 파이프라인 트랙 채용공고 갭 3개([N] Kafka 필수·[N] ClickHouse 우대·[N] Grafana 우대) 단일 프로젝트로 해소
참고: project_brief.md (재검토 후 규모 30% 축소된 v2)

---

## 1. 결정사항 요약

| # | 항목 | 결정 |
|---|------|------|
| 1 | 환경 | Docker Desktop + Java 17 + Gradle/IntelliJ ✓ |
| 2 | 일정 | 평일 야간 + 주말, 10일 + 자소서 반영 1.5일 |
| 3 | 모듈 구조 | Gradle 멀티 2모듈 (ad-event-app + ad-event-domain) |
| 4 | Docker 컨테이너 | 6개 (Kafka·Zookeeper·ClickHouse·MariaDB·Prometheus·Grafana) |
| 5 | Kafka Topic | `ad.click.events` / `ad.impression.events` / `ad.event.dlq` |
| 6 | Consumer 전략 | At-least-once + idempotent producer + Manual Ack + 100건 배치 INSERT + DLQ 1회 재시도 |
| 7 | ClickHouse 스키마 | `ad_events` MergeTree + `ad_events_hourly` Materialized View → SummingMergeTree |
| 8 | ClickHouse JDBC | `com.clickhouse:clickhouse-jdbc:0.6.x` (공식 드라이버) |
| 9 | API | 5개 (POST 2 / GET 3) |
| 10 | Grafana 패널 | 3개 (Kafka·ClickHouse·JVM+HTTP) + 알람 1개 |
| 11 | 데이터 생성 | 하이브리드 (시나리오 A: k6 부하 / 시나리오 B: ClickHouse 직접 적재) |
| 12 | TDD 범위 | 도메인 핵심 로직(Producer/Consumer/DLQ) — DTO/Entity는 면제 |
| 13 | 자소서 반영 | Day 8 측정 → Day 9 1차 자소서 → Day 11 2차 자소서 |

---

## 2. 모듈 구조 (Gradle 멀티 2모듈)

### `ad-event-domain` (도메인 모듈)
```
src/main/java/com/example/adevent/domain/
├── event/
│   ├── AdEvent.java                    # 도메인 객체 (campaign_id, event_type, event_time, ...)
│   ├── EventType.java                  # Enum: CLICK, IMPRESSION
│   ├── DeviceType.java                 # Enum: MOBILE, DESKTOP, TABLET
│   └── AdEventDto.java                 # Kafka 직렬화용 DTO
├── campaign/
│   ├── Campaign.java                   # JPA Entity
│   └── CampaignStatus.java             # Enum: ACTIVE, PAUSED
├── stats/
│   ├── HourlyStats.java                # 집계 결과 객체
│   └── CampaignCtr.java                # CTR 계산 결과 객체
└── port/
    ├── EventPublisher.java             # 인터페이스 (Kafka Producer 추상화)
    ├── EventStorage.java               # 인터페이스 (ClickHouse 적재 추상화)
    └── FailedEventLogger.java          # 인터페이스 (DLQ 처리 이력)
```

분리 기준: **외부 의존성 없는 순수 도메인** (Spring·Kafka·ClickHouse 라이브러리 미사용).
인터페이스(port)만 도메인에 두고 구현체(adapter)는 ad-event-app에 둠 → 헥사고널 일부 적용으로 멀티 모듈 우대 매칭 강화.

### `ad-event-app` (애플리케이션 모듈)
```
src/main/java/com/example/adevent/app/
├── AdEventApplication.java             # @SpringBootApplication 진입점
├── config/
│   ├── KafkaConfig.java                # Producer/Consumer 설정
│   ├── ClickHouseConfig.java           # JDBC 설정
│   ├── PrometheusConfig.java           # Micrometer 설정
│   └── DataSourceConfig.java           # MariaDB JPA 설정
├── adapter/in/
│   └── web/
│       ├── AdEventController.java       # POST /events/click, /events/impression
│       ├── CampaignStatsController.java # GET /campaigns/{id}/stats, /ctr
│       └── DlqAdminController.java      # GET /admin/failed-events
├── adapter/out/
│   ├── kafka/
│   │   ├── KafkaEventPublisher.java     # implements EventPublisher
│   │   ├── AdEventConsumer.java         # @KafkaListener
│   │   └── DlqConsumer.java             # @KafkaListener (1회 재시도)
│   ├── clickhouse/
│   │   ├── ClickHouseEventStorage.java  # implements EventStorage (배치 INSERT)
│   │   └── ClickHouseStatsRepository.java # 집계 쿼리
│   └── persistence/
│       ├── CampaignRepository.java      # JPA Repository (MariaDB)
│       └── FailedEventJpaLogger.java    # implements FailedEventLogger
├── service/
│   ├── AdEventService.java              # 도메인 사용 사례 (Producer 호출)
│   ├── CampaignStatsService.java        # 집계 조회 사용 사례
│   └── EventBatchAccumulator.java       # 100건 배치 누적 로직
└── seed/
    └── EventDataSeeder.java             # @Profile("seed") — Faker 기반 ClickHouse 직접 적재
```

분리 효과:
- 도메인 모듈은 **이식성** 확보 (다른 메시지 큐·OLAP 교체 시 인터페이스만 갈아끼움)
- 멀티 모듈 우대 매칭 + 면접에서 "왜 모듈 분리했는가" 답변 가능 ("도메인을 인프라 라이브러리로부터 격리")

---

## 3. Docker Compose 구성

### 컨테이너 6개
```yaml
services:
  zookeeper:    # confluentinc/cp-zookeeper:7.5.x
  kafka:        # confluentinc/cp-kafka:7.5.x (1GB 힙)
  clickhouse:   # clickhouse/clickhouse-server:24.x (2GB 힙)
  mariadb:      # mariadb:11.x (메타 DB)
  prometheus:   # prom/prometheus:v2.x
  grafana:      # grafana/grafana:10.x (대시보드 자동 프로비저닝)
```

### RAM 분배 (~6GB 예상)
- Kafka 1GB + ClickHouse 2GB + MariaDB 0.5GB + Prometheus 0.3GB + Grafana 0.3GB + Zookeeper 0.5GB + Java 앱 1.5GB = **약 6.1GB**
- 호스트 16GB 가정 시 충분

### 1-shot 기동
- `docker compose up -d` 단일 명령
- Kafka topic 자동 생성 스크립트 (`init-topics.sh`)
- ClickHouse 스키마 자동 적용 (`init-clickhouse.sql` 마운트)
- Grafana 대시보드 자동 프로비저닝 (`grafana-dashboards/*.json` 마운트)
- Prometheus 스크레이핑 자동 등록 (`prometheus.yml` 마운트)

---

## 4. Kafka 설계

### Topic 설계
| Topic | Partition | Replication | 보존 |
|-------|-----------|-------------|------|
| ad.click.events | 3 | 1 (로컬) | 7일 |
| ad.impression.events | 3 | 1 | 7일 |
| ad.event.dlq | 1 | 1 | 30일 (장기 보관) |

### Partition 전략
- Key: `campaign_id` → 같은 캠페인 이벤트는 같은 파티션 → 캠페인별 순서 보장
- Consumer 3개 = Partition 3개 → 캠페인 균등 분배 + 병렬 처리

### Producer 설정
```properties
acks=all                              # 모든 ISR 확인
retries=3                             # 재시도 (네트워크 일시 장애)
enable.idempotence=true               # 중복 발행 방지
max.in.flight.requests.per.connection=5
```

### Consumer 설정
```properties
group.id=ad-event-consumer
enable.auto.commit=false              # Manual Ack
auto.offset.reset=earliest
max.poll.records=100                  # 배치 누적 단위
ack-mode: MANUAL_IMMEDIATE
```

### 보장 수준
- **At-least-once + idempotent producer + DLQ 1회 재시도** = 광고 이벤트 도메인 적합
- Exactly-once는 미보장 (Kafka transactional producer 미사용)
- 면접 답변 카드: "광고 이벤트는 손실 허용도 < 중복 허용도. ClickHouse `event_id` PK 중복 INSERT 방지로 멱등성 확보"

### DLQ 정책 (003 휴머스온과 차별)
- **003 휴머스온**: 멀티채널 알림 = 전송 보장이 핵심 → 3회 재시도
- **007 광고 이벤트**: 운영 가시성 + 빠른 알람이 핵심 → 1회 재시도 후 즉시 FAILED 기록 + Grafana 알람
- 면접 답변 카드: "재시도 횟수는 비즈니스 도메인에 따라 다름. 알림은 전송 보장, 광고 이벤트는 가시성 + 빠른 운영 개입이 우선"

---

## 5. ClickHouse 설계

### 라이브러리
```gradle
implementation 'com.clickhouse:clickhouse-jdbc:0.6.5'
```

### 원본 테이블 (`ad_events`)
```sql
CREATE TABLE ad_events (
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
```

### Materialized View (`ad_events_hourly`)
```sql
CREATE MATERIALIZED VIEW ad_events_hourly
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

→ `ad_events`에 INSERT 발생 시 Materialized View가 자동으로 시간대별 집계 적재.
→ 집계 쿼리는 `ad_events_hourly`에서만 조회 → 100만 건 raw 스캔 회피.

### 배치 INSERT 패턴
```java
ClickHouseEventStorage.bulkInsert(List<AdEvent> events) {
    // 100건 누적 시 또는 5초 경과 시 호출
    String sql = "INSERT INTO ad_events VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)";
    try (PreparedStatement ps = conn.prepareStatement(sql)) {
        for (AdEvent event : events) {
            // bind parameters
            ps.addBatch();
        }
        ps.executeBatch();
    }
}
```

---

## 6. 데이터 생성 전략 (시나리오별 분리)

### 시나리오 A: Kafka 비동기 효과 측정 (Day 8)
- **목적**: API 응답시간 + TPS 측정
- **방식**: k6 부하 스크립트가 동시 100 사용자로 광고 이벤트 발송
- **경로**: k6 → POST /events/click → Kafka Producer → 즉시 응답
- **데이터 규모**: ~6,000건/분 × 1분 = ~6,000건 (Kafka 처리 + Consumer 적재 검증용)
- **Before**: 같은 API의 동기 INSERT 버전 (피처 토글 `app.event.publish.mode=sync|kafka`)
- **After**: Kafka 비동기 버전

### 시나리오 B: ClickHouse Materialized View 효과 측정 (Day 10)
- **목적**: 집계 쿼리 응답 시간 측정
- **방식**: ClickHouse 직접 적재 (Kafka 우회) — 100만 건 빠른 시드
- **경로**: `EventDataSeeder` (@Profile("seed")) → ClickHouse JDBC bulkInsert → 자동 MV 적재
- **데이터 규모**: 100만 건 (campaign 10개 × user 10만 명 × event 균등 분포)
- **시드 시간**: ClickHouse `INSERT FROM SELECT generateRandom()` 활용 시 ~10초
  - 보조: Faker 기반 EventDataSeeder (재현성 확보용 옵션)
- **Before**: `SELECT campaign_id, toStartOfHour(event_time), countIf(...) FROM ad_events GROUP BY ... WHERE ...` (원본 GROUP BY)
- **After**: `SELECT campaign_id, event_hour, click_count FROM ad_events_hourly WHERE ...` (MV 사전 집계)

> **중요**: 두 시나리오의 데이터 생성 경로는 명확히 분리. 시나리오 B는 Kafka 우회로 측정하므로 "Kafka 효과"가 아닌 "ClickHouse MV 효과"만 측정. 자소서 문장도 두 효과를 분리 어필.

---

## 7. Grafana / Prometheus 설계

### 패널 3개
| 패널 | 메트릭 | 출처 |
|------|--------|------|
| 패널 1 (Kafka) | Producer TPS / Consumer Lag / DLQ 발생 건수 | Spring Kafka Micrometer |
| 패널 2 (ClickHouse) | 배치 INSERT 처리율 / 집계 쿼리 P50/P95 / 적재 실패율 | 커스텀 Micrometer Counter/Timer |
| 패널 3 (JVM+HTTP) | 힙 사용량 / GC 빈도 / HTTP 응답시간 / 에러율 | Micrometer JVM + HTTP |

### 알람 규칙
- **알람 1**: `kafka_consumer_lag > 1000` 5분 지속 시 알람 (Grafana 알람 패널)

### Prometheus 스크레이핑
```yaml
scrape_configs:
  - job_name: 'ad-event-app'
    metrics_path: '/actuator/prometheus'
    static_configs:
      - targets: ['host.docker.internal:8080']
    scrape_interval: 5s
```

### 자동 프로비저닝
- `grafana/provisioning/datasources/prometheus.yml` — Prometheus 데이터 소스 자동 등록
- `grafana/provisioning/dashboards/ad-event.json` — 대시보드 자동 로드

---

## 8. 측정 시나리오 (자소서 핵심 수치)

### 시나리오 A 측정 (Day 8)

```bash
# Before: 동기 INSERT
APP_EVENT_PUBLISH_MODE=sync ./gradlew bootRun
k6 run k6/scenario-a.js  # 동시 100, 60초

# After: Kafka 비동기
APP_EVENT_PUBLISH_MODE=kafka ./gradlew bootRun
k6 run k6/scenario-a.js
```

**예상 결과 (목표 — 측정 후 실측 업데이트)**:
| 측정 항목 | Before (동기 MariaDB) | After (Kafka 비동기) |
|----------|---------------------|---------------------|
| 평균 응답시간 | ~150ms | < 10ms |
| P95 응답시간 | ~200ms | < 20ms |
| TPS | ~600 | > 5,000 |

### 시나리오 B 측정 (Day 10)

```bash
# 1. 시드 (ClickHouse 직접 적재)
SPRING_PROFILES_ACTIVE=seed,measure ./gradlew bootRun
# → EventDataSeeder가 100만 건 적재

# 2. Before/After 측정 (10회 반복 평균)
clickhouse-client --query "SELECT ... FROM ad_events GROUP BY ..." # Before
clickhouse-client --query "SELECT ... FROM ad_events_hourly WHERE ..." # After
```

**예상 결과**:
| 측정 항목 | Before (원본 GROUP BY) | After (MV) |
|----------|---------------------|------------|
| 100만 건 캠페인별 시간대 집계 | ~3초 | < 100ms |

---

## 9. 테스트 전략

### TDD 적용 (RED-GREEN-REFACTOR)
- **도메인 모듈**: 핵심 로직 100% (AdEvent 검증, EventType 변환, HourlyStats 계산)
- **EventBatchAccumulator**: 100건/5초 트리거 로직 (단위 테스트)
- **AdEventConsumer**: Manual Ack + DLQ 분기 (Testcontainers Kafka)
- **DlqConsumer**: 1회 재시도 후 FAILED 기록 (Testcontainers Kafka + MariaDB)
- **ClickHouseEventStorage.bulkInsert**: 배치 INSERT (Testcontainers ClickHouse)

### TDD 면제
- DTO·Entity getter/setter
- Spring `@Configuration` 클래스
- Grafana JSON 대시보드 (수동 확인)
- Docker Compose 설정 (수동 기동 확인)

### 통합 테스트
- `@SpringBootTest` + Testcontainers 6개 컨테이너 (Kafka·Zookeeper·ClickHouse·MariaDB만 — Prometheus·Grafana 제외)
- 시나리오: 이벤트 POST → Kafka 발행 → Consumer 적재 → ClickHouse 조회 검증

### 커버리지 목표
- 도메인 모듈: 100%
- 적재·재시도 로직: 90%+
- 컨트롤러: 80%+
- 전체: 75%+ (006 패턴 완화)

---

## 10. 진행 단계 (10일 + 자소서 반영 1.5일)

| 일차 | 작업 | 산출물 | 완료 기준 |
|------|------|--------|----------|
| 1일 | Docker Compose 환경 구성 (6개 컨테이너) + Gradle 멀티 모듈 초기화 + git init | 1-shot 기동 + clean baseline | `docker compose up -d` 성공, `./gradlew build` 통과 |
| 2일 | 도메인 모듈 작성 (AdEvent·Campaign·port 인터페이스) + 핵심 로직 TDD | ad-event-domain | 도메인 단위 테스트 100% 통과 |
| 3일 | Kafka Producer + 이벤트 수집 REST API 2개 (TDD) + 동기 INSERT 모드 | Producer 부분 + 피처 토글 | Testcontainers Kafka 통합 테스트 통과 |
| 4일 | Kafka Consumer + 100건 배치 누적 + DLQ 1회 재시도 (TDD) | Consumer + DLQ | Testcontainers 시나리오 테스트 통과 |
| 5일 | ClickHouse 스키마 + Materialized View + ClickHouseEventStorage bulkInsert | DDL + Storage 어댑터 | Testcontainers ClickHouse 적재 검증 |
| 6일 | 집계 쿼리 API 2개 (`/stats`, `/ctr`) + DLQ 처리 이력 조회 API + EventDataSeeder | Query 컨트롤러 + Seeder | API 응답 검증 + Seeder 100건 시드 검증 |
| 7일 | Prometheus + Grafana 대시보드 3개 패널 + 알람 1개 | grafana-dashboards/ + prometheus.yml | Grafana 대시보드 정상 표시 |
| 8일 | **시나리오 A 측정** (k6 동시 100유저 / Before vs After) | benchmark_a.md | P95·TPS 수치 표 작성 |
| 9일 | **자소서 1차 반영** (인라이플 미디어 트랙 자소서 2회차 작성) + 인라이플 지원 | 인라이플미디어_v2.txt + 지원 완료 | 자소서 항목2 두 번째 문단 교체 |
| 10일 | **시나리오 B 측정** (100만 건 시드 + GROUP BY vs MV 비교) | benchmark_b.md | 응답시간 수치 표 작성 |
| 11일 (오전) | README + 시퀀스 다이어그램 + 운영 고려사항 | README.md | 외부 검토 가능 수준 |
| 11일 (오후) | **자소서 2차 보강** + 면접 카드 정리 | 인라이플미디어_v3.txt + interview-prep.md | 시나리오 B 수치 추가 |

> Day 8과 9 분리: 측정 + 자소서 반영을 같은 날 하지 않음 (이전 디자인의 빡빡한 일정 결함 해소)

---

## 11. 리스크 및 대응

| 리스크 | 대응 |
|--------|------|
| ClickHouse 100만 건 적재 시간 | `INSERT FROM SELECT generateRandom()` 활용 → ~10초. Faker는 보조 |
| Docker 6개 컨테이너 RAM 부담 | Kafka 1GB·ClickHouse 2GB 힙 명시. 호스트 16GB 가정 |
| TDD 시간 초과 | 도메인·적재·DLQ만 TDD. DTO/Entity/Config는 면제. 005 작업 완료 회차에 비해 30% 시간 절약 |
| Phase 1 일정 미달 (Day 7까지) | Grafana 패널 1개로 축소. 측정만 우선 확보 |
| Spring Kafka 3.x ↔ Spring Boot 3.x 호환성 | 공식 호환 매트릭스 참조 (Spring Boot 3.2 → Spring Kafka 3.1) |
| ClickHouse JDBC 드라이버 메모리 | 배치 사이즈 100건 (1만 건 한 번에 INSERT 시 OOM 가능) |
| Windows + Docker Desktop 한글 경로 이슈 | 프로젝트 경로에 한글 포함(`광고이벤트파이프라인`) → 마운트 경로는 영문화 권장 (`docker-mounts/` 같은 영문 폴더 사용) |
| 면접에서 "왜 1회만 재시도?" | 답변 카드 보유 (003 알림과 도메인 트레이드오프) |
| 인라이플 채용 마감 (마감일 미명시) | Day 9 자소서 1차 반영 → 즉시 지원으로 마감 리스크 최소화 |

---

## 12. 자소서 활용 (Day 9 1차 + Day 11 2차)

### Day 9 1차 반영 (시나리오 A 수치만)

**인라이플 미디어 트랙 자소서 항목2 두 번째 문단 교체**:
```
캐싱·메시지 기반 비동기 통신 영역에서는 사이드 프로젝트로 광고 이벤트 스트리밍
파이프라인을 직접 구축한 경험이 있습니다. Kafka Producer/Consumer로 광고 SDK 콜백을
비동기 수집해 동기 INSERT 대비 광고 이벤트 수집 API의 P95 응답시간을 [실측]→[실측]로
약 [N]% 단축하고, 동시 100 사용자 부하에서 TPS를 [N]배 이상 끌어올린 바 있습니다.
ClickHouse Materialized View와 Grafana 대시보드는 학습·구축 진행 중이며, DLQ 1회
재시도 정책으로 광고 이벤트 도메인의 운영 가시성을 우선 확보한 결과입니다.
```

### Day 11 2차 보강 (시나리오 B + Grafana 수치 추가)
```
... ClickHouse Materialized View로 100만 건 캠페인 집계 쿼리를 [실측]→[실측]로 단축하고,
Grafana 대시보드로 Kafka Consumer Lag·ClickHouse INSERT 처리율·JVM 메트릭을 실시간
모니터링하며 운영 가시성을 확보한 결과입니다.
```

### 스킬 태그 갱신 (Day 11 완료 후)
1순위 추가: Kafka (Producer/Consumer 직접 구현, DLQ, Manual Ack)
2순위 추가: ClickHouse (MV, 100만 건 집계 가속), Grafana + Prometheus (3패널 직접 구성), 멀티 모듈 Spring (Gradle 2모듈 + 헥사고널 일부 적용)
3순위(학습 중)에서 제거: Kafka, ClickHouse, Grafana/ELK

---

## 13. 인라이플 채용공고 매칭 확인 (007 완료 후)

| 요건 | 분류 | 매칭 변화 |
|------|------|---------|
| Kafka 분산 시스템 | 필수 | [N]→[I] 전환 (필수 +10점) |
| ClickHouse OLAP | 우대 | [N]→[I] 전환 (우대 +6점) |
| 모니터링/로그 (Grafana) | 우대 | [N]→[I] 전환 (우대 +4점) |
| 멀티 모듈 Spring | 우대 | [△]→[I] 전환 (우대 +1점) |
| 대용량 데이터 집계 | 우대 | [I] 강화 (100만 건 실증 추가) |

**합산 효과**: 11회차 자소서 86점 → 자소서 2회차 92~95점 진입 가능
**합격률**: 60~70% → 80~85% 진입 가능

---

## 14. 다음 단계

1. 사용자 spec 문서 검토 → 승인
2. `superpowers:writing-plans` 호출 → 10일치 태스크를 2~5분 단위로 분해
3. `superpowers:using-git-worktrees` 호출 → `gap-project/007-ad-event-pipeline` 격리 환경 (007 폴더에 git init부터)
4. `superpowers:subagent-driven-development` + `superpowers:test-driven-development` 호출 → 모듈별 병렬 구현
5. Day 9 시점 자소서 반영을 위한 마일스톤 알람 (writing-plans에서 명시)
