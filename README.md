# 광고 이벤트 파이프라인 (Kafka + ClickHouse + Grafana)

> 리타겟팅 광고 플랫폼에서 발생하는 클릭·노출 이벤트를 **비동기로 수집 → 배치 적재 → 실시간 집계 → 대시보드 시각화**까지 흐르게 한 학습 프로젝트.
> AD Tech 백엔드 공고(인라이플, 모비온 등)의 우대 스택을 실제로 다뤄본 기록.

## 🏗️ 전체 구조

```
                      ┌──────────────────────────────────────────────┐
                      │  Docker Compose (6 containers)               │
                      └──────────────────────────────────────────────┘

 [curl/클라이언트]
       │ POST /events/click, /events/impression
       ▼
 ┌─────────────────┐    Kafka        ┌─────────────────┐   batch 100건
 │  Spring Boot    │────topic───────▶│  Consumer       │─────────────▶  ClickHouse
 │  (ad-event-app) │                 │  (배치 누적)     │                (ad_events)
 └─────────────────┘                 └────────┬────────┘                     │
       │                                      │ 실패 시                       │ Materialized View
       │ /actuator/prometheus                 │ DLQ + 1회 재시도              │ 자동 집계
       ▼                                      ▼                               ▼
 ┌─────────────────┐                 ┌─────────────────┐           ┌─────────────────┐
 │   Prometheus    │                 │ MariaDB         │           │ ad_events_hourly│
 │  (5초 스크랩)   │                 │ failed_event_log│           │ (시간대별 집계) │
 └────────┬────────┘                 └─────────────────┘           └────────┬────────┘
          │                                                                  │
          ▼                                                                  ▼
 ┌─────────────────┐                                              GET /campaigns/{id}/ctr
 │    Grafana      │                                              GET /campaigns/{id}/stats
 │   (대시보드)    │                                              GET /admin/failed-events
 └─────────────────┘
```

## 🛠️ 기술 스택

| 계층 | 사용 기술 |
|------|---------|
| API | Spring Boot 3.2, Java 17, REST |
| 메시징 | Apache Kafka (Producer/Consumer, DLQ 재시도) |
| 저장소 (OLAP) | ClickHouse 24.3 (배치 INSERT + Materialized View) |
| 저장소 (OLTP) | MariaDB 11 (실패 이벤트 이력 JPA) |
| 모니터링 | Prometheus + Grafana (Micrometer 노출) |
| 인프라 | Docker Compose, Gradle 멀티 모듈 |
| 테스트 | JUnit 5, Mockito, TDD (단위 테스트 24개) |

## 🚀 실행 방법

```bash
# 1) 6개 컨테이너 기동
docker compose -f docker/docker-compose.yml up -d

# 2) 앱 기동 (Java 17 필요)
./gradlew :ad-event-app:bootRun

# 3) 이벤트 발송
curl -X POST http://localhost:8080/events/click \
  -H "Content-Type: application/json" \
  -d '{"campaign_id":1,"user_id":1,"ad_unit_id":50,"device_type":"MOBILE","country_code":"KR","revenue":0.50}'

# 4) 캠페인 CTR 조회
curl "http://localhost:8080/campaigns/1/ctr?from=2026-04-14T00:00:00Z&to=2026-04-21T23:00:00Z"

# 5) 대시보드 접속 (admin/admin)
# Grafana:    http://localhost:3000
# Prometheus: http://localhost:9090
```

## 📊 대시보드 스크린샷

### Grafana — 광고 이벤트 파이프라인 오버뷰
![Grafana 대시보드](docs/screenshots/01-grafana-dashboard.png)
- **HTTP 요청 처리량**: URI별 초당 요청 수
- **JVM Heap 메모리**: G1 GC 영역별 사용량
- **API 누적 요청 수**: URI × 상태 코드별 (202 정상 / 500 오류 분리)

### Prometheus Targets
![Prometheus Targets](docs/screenshots/02-prometheus-targets.png)
`ad-event-app` 타겟이 `UP` 상태로 5초마다 수집됨.

### Prometheus 쿼리 그래프
![Prometheus Graph](docs/screenshots/03-prometheus-graph.png)
`/events/click` 30건, `/events/impression` 15건 누적 차트.

## 🔑 대량 데이터 시딩 (Day 10 측정용, 현재는 1만 건 사전 검증만)

```bash
SPRING_PROFILES_ACTIVE=seed APP_SEED_COUNT=10000 \
  ./gradlew :ad-event-app:bootRun

# 1만 건 실측 결과: 3,972ms 적재 (초당 2,517건)
# Materialized View 자동 압축: 10,003 raw → 1,681 집계 row (≈6배 압축)
```

## 🧭 학습 포인트

1. **Kafka 기반 비동기 처리**로 API 응답시간과 적재 처리량 분리. Consumer는 100건 배치 후 일괄 INSERT.
2. **DLQ + 1회 재시도**로 광고 도메인의 "손실 허용도 < 중복 허용도" 특성 반영. 재시도 실패는 MariaDB에 영구 기록.
3. **ClickHouse Materialized View**로 시간대별 집계를 적재 시점에 자동 수행. 조회 시 1억 건 `GROUP BY` 대신 수천 row만 스캔.
4. **멀티 모듈 Gradle**: `ad-event-domain` (순수 도메인, Spring 의존 없음) + `ad-event-app` (어댑터·설정). 헥사고널 `port/adapter` 분리로 테스트 용이성 확보.
5. **Micrometer → Prometheus → Grafana** 연동으로 운영 가시성 확보. 대시보드는 `provisioning/`에 JSON으로 Git 관리.

## 🧪 테스트 현황

```
ad-event-domain:  14개 (AdEvent, AdEventDto, CampaignCtr)
ad-event-app:     10개 (Service 토글, JpaLogger, StatsRepository, StatsService, DlqAdmin)
─────────────────────
합계:             24개 (전부 통과)
```

## 📁 모듈 구조

```
.
├── ad-event-domain/           # 순수 도메인 + port 인터페이스
│   ├── event/     (AdEvent, EventType, DeviceType, AdEventDto)
│   ├── campaign/  (Campaign, CampaignStatus)
│   ├── stats/     (HourlyStats, CampaignCtr)
│   └── port/      (EventPublisher, EventStorage, FailedEventLogger)
├── ad-event-app/              # Spring Boot 어댑터 + 설정
│   ├── adapter/in/web/        (AdEventController, CampaignStatsController, DlqAdminController)
│   ├── adapter/out/kafka/     (KafkaEventPublisher, AdEventConsumer, DlqConsumer)
│   ├── adapter/out/clickhouse/(ClickHouseEventStorage, ClickHouseStatsRepository)
│   ├── adapter/out/persistence/(FailedEventJpaEntity/Repository/Logger)
│   ├── service/               (AdEventService, CampaignStatsService, EventBatchAccumulator)
│   ├── seed/                  (EventDataSeeder — @Profile("seed"))
│   └── config/                (KafkaConfig, ClickHouseConfig, MariaDbDataSourceConfig)
└── docker/                    # compose + grafana/prometheus provisioning
```
