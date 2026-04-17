# 프로젝트 007: 광고 이벤트 스트리밍 파이프라인 (Kafka + ClickHouse + Grafana)

생성일: 2026-04-16
재검토일: 2026-04-16 (규모 30% 축소·자소서 문장 정직성 보강)
갭 기반: 인라이플 미디어/대용량 데이터 파이프라인 트랙 채용공고
- [N] Kafka 분산 시스템 경험 (필수)
- [N] ClickHouse 쿼리 최적화·튜닝 경험 (우대)
- [N] 모니터링·로그 기반 운영 (Grafana, ELK 등) (우대)
난이도: ★★★★☆
예상 기간: 2주 (10 작업일, 퇴근 후 평일 + 주말 기준)

---

## 목적

> "(주)인라이플 백엔드 개발자(JAVA) 미디어/대용량 데이터 파이프라인 트랙 지원 기준,
>  광고/미디어 이벤트 처리의 핵심 기술 3종(Kafka 비동기 메시징 + ClickHouse OLAP 집계
>  + Grafana 운영 모니터링)을 단일 파이프라인으로 직접 구현하고, 의미 있는 Before/After
>  수치를 측정하여 자기소개서에 어필할 포트폴리오를 만든다."

인라이플 채용공고의 핵심 직무인 "MariaDB·ClickHouse·Redis·Kafka 활용 고성능 데이터 처리
파이프라인 설계·운영"에 직접 대응. 광고 클릭/노출 이벤트를 Kafka로 수집해 ClickHouse에
적재하고 Grafana 대시보드로 실시간 모니터링하는 미니 광고 분석 파이프라인을 구축한다.

---

## 갭 매칭 (인라이플 미디어 트랙)

| 갭 기술 | 매칭 우선순위 | 채용공고 분류 | 11회차 평가 점수 영향 |
|--------|-------------|------------|------------------|
| Kafka | 1순위 (필수 단일 FAIL) | 필수 | [N]→[I] 시 필수 점수 +10점 |
| ClickHouse | 2순위 | 우대 | [N]→[△] 시 +2점, [△]→[I] 시 +6점 |
| Grafana | 3순위 | 우대 | [N]→[△] 시 +1점, [△]→[I] 시 +4점 |

**합산 효과**: 11회차 자소서 86점 → 2회차 수정 시 92~95점 진입 가능
→ 합격률 60~70% → 80~85% 진입 가능

---

## 기술 스택

| 영역 | 기술 | 선택 이유 |
|------|------|----------|
| 언어/프레임워크 | Java 17 + Spring Boot 3.x | 이력서 주력 기술, 인라이플 필수 |
| 메시지 큐 | Apache Kafka 3.x + Spring Kafka | 인라이플 필수 분산 시스템 |
| OLAP DB | ClickHouse 24.x | 인라이플 우대 (광고/미디어 데이터 집계) |
| 모니터링 | Grafana + Prometheus | 인라이플 우대 (Grafana, ELK 등) |
| 메타 DB | MariaDB 11.x | 인라이플 필수 RDBMS |
| 인프라 | Docker Compose (전 컴포넌트 1-shot 기동) | 005·006 multi-stage 패턴 재사용 |
| 테스트 | JUnit 5 + Testcontainers (Kafka, ClickHouse) | 통합 테스트 |
| 부하 측정 | k6 (단일 부하 시나리오) | Before/After API 응답시간 측정 |
| 빌드 | Gradle (멀티 모듈 2개) | 인라이플 우대 "멀티 모듈 Spring" 매칭 |

**멀티 모듈 구조 (2모듈 — 학습 부담 최소화하면서 우대 매칭 확보)**:
```
ad-event-pipeline/
├── ad-event-app/      # Kafka Producer + Consumer + Query API (단일 부트 앱)
└── ad-event-domain/   # 공통 도메인/이벤트 모델 (별도 모듈로 분리)
```

> 4모듈 → 2모듈 축소 이유: 학습 시간 보존. 멀티 모듈 우대 매칭은 2모듈로도 충족.

**Phase 2 (옵션, 시간 여유 시)**:
- Loki + Promtail 로그 수집
- 4번째 Grafana 패널 (HTTP 응답 시간 분포)
- 추가 모듈 분리 (collector / consumer / query 3분할)

---

## 학습 목표 (우선순위 순)

### 목표 1: Kafka Producer/Consumer — 광고 이벤트 비동기 수집·처리

- [ ] Spring Kafka Producer 설정 (bootstrap servers, JSON serializer, idempotent producer)
- [ ] 이벤트 Topic 설계: `ad.click.events`, `ad.impression.events`, `ad.event.dlq`
- [ ] Partition 전략: campaign_id 기반 → 캠페인별 순서 보장 + Consumer 병렬 처리
- [ ] 발송 REST API → Kafka 메시지 발행 → 즉시 응답 반환 (광고 SDK 콜백 패턴 가정)
- [ ] Consumer Group 설계: ClickHouse 적재용 1개 (단순화)
- [ ] `@KafkaListener` Manual Ack: 적재 성공 시에만 offset commit
- [ ] DLQ Topic으로 실패 이벤트 1회 재시도 후 메타 DB에 FAILED 기록
  > 003 휴머스온(3회 재시도)과 차별: 재시도 정책의 트레이드오프(1회 vs 3회)를 자소서/면접에서 비교 설명 가능

### 목표 2: ClickHouse 적재·집계 — 컬럼 지향 OLAP 활용

- [ ] ClickHouse 스키마 설계: `ad_events` MergeTree 테이블
  - Engine: `MergeTree()`
  - Partition by: `toYYYYMMDD(event_time)`
  - Order by: `(campaign_id, event_time)`
- [ ] 시간대별 집계 머터리얼라이즈드 뷰 1개: `ad_events_hourly`
  - Engine: `SummingMergeTree`로 단순화 (이벤트 카운트 합산만)
  - 주의: SummingMergeTree와 MaterializedView 둘 다 사용 — Materialized View가 SummingMergeTree로 결과를 적재하는 구조
- [ ] Kafka Consumer → 100건 단위 배치 INSERT (배치 인서트 성능 학습)
- [ ] 집계 쿼리 API 2개: 캠페인별 시간대 클릭 수, CTR(Click-Through Rate)
- [ ] **의미 있는 Before/After 비교** (단일 시나리오):
  - Before: 같은 ClickHouse `ad_events` 원본 테이블에서 `GROUP BY` 즉시 집계
  - After: `ad_events_hourly` Materialized View 사전 집계 결과 조회
  - 100만 건 데이터 기준 동일 조건 비교 → "원본 GROUP BY 대비 Materialized View 사전 집계 가속" 측정
  > 이 비교는 "왜 MySQL을 안 썼나"라는 면접 질문이 나오지 않는 자연스러운 비교

### 목표 3: Grafana 모니터링 — 운영 가시성 확보

- [ ] Spring Boot Actuator + Micrometer Prometheus 노출
- [ ] Prometheus 데이터 소스 + Grafana 대시보드 구성
- [ ] 대시보드 패널 3종 (Phase 1 핵심):
  - **패널 1**: Kafka Producer/Consumer TPS + Consumer Lag + DLQ 발생 건수
  - **패널 2**: ClickHouse 배치 INSERT 처리율 + 집계 쿼리 응답 시간 P50/P95
  - **패널 3**: JVM 힙 사용량 + GC 빈도 + HTTP API 응답 시간/에러율 (1패널 통합)
- [ ] 알람 규칙 1개: Consumer Lag > 1000 시 알람

### 목표 4: 핵심 Before/After 측정 (단일 부하 시나리오)

- [ ] **시나리오 A (Kafka 효과 측정)**: 광고 이벤트 수집 API 응답시간 비교
  - **Before**: REST API → 동기 MariaDB INSERT → 응답
  - **After**: REST API → Kafka Producer 발행 → 즉시 응답
  - k6: 동시 100 사용자 / 1분간 광고 이벤트 발송
  - 측정: 평균/P95/P99 응답시간, TPS, 에러율
- [ ] **시나리오 B (ClickHouse Materialized View 효과 측정)**:
  - Before: `ad_events` 원본 테이블 GROUP BY 즉시 집계
  - After: `ad_events_hourly` Materialized View 조회
  - 100만 건 데이터 기준
  - 측정: 동일 캠페인별 시간대 집계 쿼리 응답 시간

> **데이터 규모 100만 건 (1,000만에서 축소)**: 로컬 적재 시간 ~3분, 측정 시간 적정

---

## 도메인 설계

최소 엔티티 (학습 목표 집중):

```
[메타 DB - MariaDB]
Campaign (캠페인 메타)
├── id, name, status (ACTIVE/PAUSED), advertiser_id
└── created_at, updated_at

FailedEventLog (DLQ 처리 이력)
├── id, event_id, error_message
├── original_topic, retry_count
└── failed_at

[OLAP DB - ClickHouse]
ad_events (Raw 이벤트 - MergeTree)
├── event_id (UUID), campaign_id, user_id
├── event_type (CLICK/IMPRESSION), event_time (DateTime)
├── ad_unit_id, device_type, country_code
└── revenue (Decimal)

ad_events_hourly (Materialized View → SummingMergeTree)
├── campaign_id, event_hour (DateTime)
├── click_count (SummingMergeTree)
├── impression_count
└── total_revenue
```

이벤트 흐름:
```
[광고 SDK 콜백 → Collector]
POST /events/click
  → AdEventController
  → KafkaProducer.publish("ad.click.events", {campaign_id, ...})
  → 즉시 202 Accepted 반환

[Consumer → ClickHouse]
ad-event-app (단일 부트)
  → @KafkaListener("ad.click.events")
  → 100건 배치 누적 (5초 또는 100건 도달 시)
  → ClickHouse JDBC bulk INSERT
  → 성공: offset commit
  → 실패: DLQ publish → 1회 재처리 → MariaDB FAILED 기록

[Query → 집계]
GET /campaigns/{id}/stats?from=...&to=...
  → AdEventQueryController
  → ClickHouse 집계 쿼리 (Materialized View 활용)
  → CTR/노출/클릭 응답
```

API 5개 (gap-to-project 원칙 준수):
1. POST /events/click (Kafka 발행)
2. POST /events/impression (Kafka 발행)
3. GET /campaigns/{id}/stats (집계 조회)
4. GET /campaigns/{id}/ctr (CTR 계산)
5. GET /admin/failed-events (DLQ 처리 이력 조회)

---

## 예상 포트폴리오 수치 (목표)

> 구현 완료 후 실제 측정값으로 업데이트

### 시나리오 A: Kafka 비동기 효과 (광고 이벤트 수집 API)

| 측정 항목 | Before (동기 MariaDB INSERT) | After (Kafka 비동기) | 개선 |
|----------|---------------------------|-------------------|------|
| 평균 응답시간 | ~150ms | < 10ms | ~94% 단축 |
| P95 응답시간 | ~200ms | < 20ms | ~90% 단축 |
| TPS (동시 100 사용자) | ~600 TPS | > 5,000 TPS | 8배+ |

### 시나리오 B: ClickHouse Materialized View 효과 (집계 쿼리)

| 측정 항목 | Before (원본 GROUP BY) | After (MV 사전 집계) | 개선 |
|----------|---------------------|-------------------|------|
| 100만 건 캠페인별 시간대 집계 | ~3초 | < 100ms | ~30배 가속 |

### 운영 안정성

| 항목 | 결과 |
|------|------|
| 발송 실패 복구율 (DLQ 1회 재시도) | > 95% (구체 수치는 측정값) |
| Grafana 대시보드 패널 수 | 3개 (Kafka·ClickHouse·JVM/HTTP) |
| Consumer 처리 지연 (1만 건) | < 10초 (배치 INSERT 100건/회) |

**자기소개서 목표 문장 (항목2 두 번째 문단 — 정직성 보강)**:
"광고 이벤트 스트리밍 파이프라인을 직접 설계해 광고 SDK 콜백을 Kafka로 비동기 수집한
경험이 있습니다. 동기 INSERT 대비 광고 이벤트 수집 API의 P95 응답시간을 200ms→20ms로
약 90% 단축하고, 동시 100 사용자 부하에서 TPS를 8배 이상 끌어올린 결과입니다.
ClickHouse Materialized View로 100만 건 캠페인 집계 쿼리를 3초→100ms 수준까지 단축한
경험과, Grafana + Prometheus 대시보드로 Kafka Consumer Lag·ClickHouse INSERT 처리율·JVM
메트릭을 실시간 모니터링하며 운영 가시성을 확보한 경험을 함께 보유하고 있습니다."

> 이 문장은 "왜 Before도 ClickHouse 안 썼나" 같은 면접 질문 유발 없음.
> Kafka 효과(시나리오 A)와 ClickHouse MV 효과(시나리오 B)를 분리 어필.

---

## 산출물 목록

- [ ] Kafka Producer/Consumer 구현 코드 (Manual Ack, DLQ 1회 재시도)
- [ ] ClickHouse 스키마 + Materialized View(SummingMergeTree) DDL + 배치 INSERT Consumer
- [ ] ClickHouse 집계 쿼리 API 2개 (캠페인별 시간대, CTR)
- [ ] Grafana 대시보드 JSON (3개 패널)
- [ ] Prometheus 스크레이핑 설정
- [ ] Docker Compose: Kafka + Zookeeper + ClickHouse + MariaDB + Prometheus + Grafana (6개 컨테이너 1-shot 기동)
- [ ] k6 부하 테스트 스크립트 + Before/After 측정 결과 (`benchmark_results.md`)
- [ ] 멀티 모듈 Gradle 설정 (2개 모듈)
- [ ] README: 광고 이벤트 흐름 시퀀스 + Topic/Partition 설계 의도 + ClickHouse MV 선택 근거 + DLQ 정책 트레이드오프 + 운영 고려사항

---

## 자기소개서 활용 (완료 후)

### 항목2(직무 역량) 두 번째 문단 — 추가 또는 교체

```
캐싱·메시지 기반 비동기 통신 영역에서는 사이드 프로젝트로 광고 이벤트 스트리밍
파이프라인을 직접 구축한 경험이 있습니다. Kafka Producer/Consumer로 광고 SDK 콜백을
비동기 수집해 동기 INSERT 대비 광고 이벤트 수집 API의 P95 응답시간을 200ms→20ms로
약 90% 단축하고, 동시 100 사용자 부하에서 TPS를 8배 이상 끌어올린 바 있습니다.
ClickHouse Materialized View로 100만 건 캠페인 집계 쿼리를 3초→100ms로 단축하고,
Grafana 대시보드로 Kafka Consumer Lag·ClickHouse INSERT 처리율·JVM 메트릭을 실시간
모니터링하며 DLQ 1회 재시도로 발송 실패 복구율 95%+를 확보한 결과입니다.
같은 파이프라인 설계 감각을 인라이플의 광고·미디어 데이터 적재·집계 영역에 곧바로
적용하고자 합니다.
```

### 항목4(협업·포부) 보강 — 모니터링 의식 강화

```
사이드 프로젝트의 광고 이벤트 파이프라인에는 Grafana + Prometheus 대시보드를 함께
구성해, 배포 직후부터 Kafka Consumer Lag·ClickHouse INSERT 처리율·HTTP 에러율을 모두
가시화한 바 있습니다. 운영 모니터링은 코드 작성과 동등한 비중으로 다뤄야 한다는
원칙을 직접 실증해 본 경험입니다.
```

### 스킬 태그 갱신 (007 완료 후)

```
1순위에 추가:
- Kafka (Producer/Consumer 직접 구현, DLQ, Manual Ack)

2순위에 추가:
- ClickHouse (Materialized View, 100만 건 집계 30배 가속)
- Grafana + Prometheus (Kafka·ClickHouse·JVM 3개 패널 직접 구성)
- 멀티 모듈 Spring (Gradle 2모듈 구성)

3순위(학습 중)에서 제거:
- Kafka, ClickHouse, Grafana/ELK (모두 직접 구현으로 [I] 전환)
```

---

## 인라이플 채용공고 매칭 확인

| 요건 | 분류 | 007 완료 후 매칭 |
|------|------|---------------|
| Java/Spring Boot 백엔드 개발 | 필수 | [I] 강화 |
| 관계형 DB (MariaDB) | 필수 | [I] 강화 (메타 DB로 직접 사용) |
| Redis 분산 시스템 | 필수 | 006 프로젝트로 이미 [I] |
| **Kafka 분산 시스템** | **필수** | **[N]→[I] 전환** ← 핵심 효과 |
| RESTful API 설계 | 필수 | [I] 강화 |
| Git 협업 | 필수 | [I] 강화 |
| **ClickHouse OLAP** | **우대** | **[N]→[I] 전환** ← 핵심 효과 |
| 대용량 데이터 집계/분석/리포트 | 우대 | [I] 추가 강화 (100만 건 집계 실증) |
| **Kafka 스트리밍/이벤트 시스템** | **우대** | **[N]→[I] 전환** |
| **모니터링/로그 (Grafana, ELK)** | **우대** | **[N]→[I] 전환** ← 핵심 효과 |
| 멀티 모듈 Spring 프로젝트 | 우대 | [△]→[I] (Gradle 2모듈 구성) |
| Docker | 우대 | [I] 강화 (전 컴포넌트 Docker Compose) |

→ 필수 1개 + 우대 4개를 단일 프로젝트로 [N]→[I] 전환
→ 11회차 평가 점수 가중 종합 68.7 → 80+ 진입 가능
→ 합격률 60~70% → 80~85% 진입 가능

---

## 진행 단계 (10일 일정 — 재배치)

| 일차 | 작업 | 산출물 |
|------|------|--------|
| 1~2일 | Docker Compose 환경 구성 (6개 컨테이너) + 멀티 모듈 Gradle 초기화 + clean baseline 확인 | 1-shot 기동 가능한 인프라 |
| 3일 | Kafka Producer + 이벤트 수집 REST API 2개 (TDD) | ad-event-app Producer 부분 |
| 4일 | Kafka Consumer + 배치 누적 + DLQ 1회 재시도 (TDD) | ad-event-app Consumer 부분 |
| 5일 | ClickHouse 스키마 + 배치 INSERT + Materialized View | DDL + Consumer ClickHouse 적재 |
| 6일 | 집계 쿼리 API 2개 + DLQ 처리 이력 조회 API | Query 컨트롤러 |
| 7일 | Prometheus + Grafana 대시보드 3개 패널 + 알람 1개 | grafana-dashboards/ |
| 8일 | 시나리오 A (Kafka 비동기) k6 측정 + 결과 정리 | benchmark_a.md |
| 9일 | 시나리오 B (ClickHouse MV) 100만 건 적재 + 측정 | benchmark_b.md |
| 10일 | README + 시퀀스 다이어그램 + 자소서 문장 작성 + 스킬 태그 갱신 | 자소서 반영 완료 |

**Phase 2 (시간 여유 시 추가 — 11~14일)**:
- Loki + Promtail 로그 수집
- 4번째 Grafana 패널 (HTTP 응답 시간 분포)
- 멀티 모듈 4분할 (collector / consumer / query / common)

---

## 갭 프로젝트 단일화 결정 근거

원래 갭 3개에 대해 별도 프로젝트 3개를 만들 수도 있으나, 단일 광고 이벤트 파이프라인으로
통합한 이유:

1. **자연스러운 도메인 통합**: 광고 이벤트 처리는 Kafka 수집 → ClickHouse 적재 → Grafana
   모니터링이 하나의 파이프라인으로 묶이는 자연스러운 도메인
2. **자소서 단일 강력 사례 우선**: 분산된 3개 사례보다 단일 사례에 3개 기술이 결합된 것이
   면접관 정독 시 더 깊이 있게 평가됨 (10회차 인라이플 LLM 96점 사례에서 검증)
3. **인라이플 직무 직접 매칭**: 채용공고의 "MariaDB·ClickHouse·Redis·Kafka 활용 고성능
   데이터 처리 파이프라인 설계·운영" 그대로의 도메인
4. **2주 내 완성 가능**: 단일 도메인이라 컨텍스트 전환 비용 최소화

---

## 재검토 변경 사항 (2026-04-16)

| 변경 항목 | Before | After | 이유 |
|---------|--------|-------|------|
| 멀티 모듈 | 4개 | 2개 | 학습 부담 축소, 우대 매칭은 2개로도 충족 |
| Loki + Promtail | Phase 1 포함 | Phase 2 옵션 | 채용공고 핵심은 Grafana, Loki는 부가 |
| 데이터 규모 | 1,000만 건 | 100만 건 | 로컬 측정 시간 단축 (1시간→3분) |
| Grafana 패널 | 4개 | 3개 | JVM+HTTP 통합으로 시간 절약 |
| DLQ 재시도 | 3회 | 1회 | 003 휴머스온과 차별 + 트레이드오프 어필 |
| Before/After 비교 | MySQL 동기 vs Kafka+ClickHouse 통합 | 시나리오 A(Kafka 효과) + 시나리오 B(MV 효과) 분리 | "왜 Before도 ClickHouse 안 썼나" 면접 질문 회피 |
| 일정 | 12일 | 10일 + Phase 2 옵션 4일 | 직장인 야간 학습 부담 고려 |
| Docker 컨테이너 | 8개 | 6개 | Loki/Promtail 제거 |

---

## 다음 액션

1. 사용자 승낙 시 superpowers basic workflow 7단계 자동 진행
2. 완료 후 `project_brief.md`의 "예상 포트폴리오 수치"를 실측값으로 업데이트
3. `skill_profile.md`의 Kafka·ClickHouse·Grafana 상태 → "구현경험" 전환
4. 인라이플 미디어 트랙 자소서 2회차 수정 시 항목2 두 번째 문단 교체로 +6~9점 추가 가능
