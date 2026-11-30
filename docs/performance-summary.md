# 성능 지표 요약

지금까지 측정한 성능 수치를 한곳에 모은 문서다. **새 측정이 아니라 각 실험 문서의 값을 옮긴 것**이며, 모든 값의 조건과 원문은 링크한 문서에 있다.

## 읽기 전에

- 장비: AMD Ryzen 5 7500F (6코어 12스레드), RAM 15.8 GB, **WSL2 위의 Docker 단일 호스트**. 클라이언트·브로커·DB·앱이 모두 같은 머신을 나눠 쓴다. 운영 환경 수치가 아니다.
- 대부분 **1회 실행**이고 통계적 의미는 없다. 경향과 자릿수를 보는 용도다.
- 스키마는 세로 구조(ADR-0012)다. 메시지 하나가 측정 행 둘(`tilt_x`, `tilt_y`)이므로 **msg/s와 rows/s는 2배 차이**가 난다. 아래 표에서 구분해 적었다.
- 설정: 배치 300건, `ChannelSize` 600, 브로커 `max_inflight_messages 600`·`max_queued_messages 200000`(TC-06 이후), persistence on.

## 1. 쓰기(수집) 처리량

| 지표 | 값 | 조건 | 출처 |
| --- | --- | --- | --- |
| **저장 용량 상한 (DB 지연 없음)** | 약 **5,650~6,250 msg/s** (11,300~12,500 rows/s) | 현재 구현(트랜잭션 + multi-row INSERT), 배치 300, 메시지당 2행 | [tc17-tenant-sessions](experiments/phase7-tc17-tenant-sessions.md), [insert-strategies](experiments/phase7-insert-strategies.md) |
| 배치(300건) 커밋 시간 | p50 **52.5 ms** / p95 59.5 ms | 위와 같은 조건 | [tc17-tenant-sessions](experiments/phase7-tc17-tenant-sessions.md) |
| 메시지당 측정 행 수의 영향 | 행 처리량은 약 11,300 rows/s로 일정, 행이 늘면 msg/s가 반비례(1행 11,079 → 2행 5,651 → 4행 2,862 msg/s) | 배치 300 | 위와 같음 |
| 트리거 오버헤드 | **29.6%** (on 11,990 vs off 15,539 rows/s) | 센서 500, 120,000행/회, 5회 중앙값. 이전 가로 구조는 약 55% | [trigger-overhead](experiments/phase7-trigger-overhead.md) |
| 배치 크기의 영향 (지연 없음) | 300 → 1,000 → 3,000건에서 12,500 → 12,665 → 11,214 rows/s. **배치를 키워도 이득이 없고 3,000건에서는 줄었다** | multirow-tx | [insert-strategies](experiments/phase7-insert-strategies.md) |
| COPY | 이득 없음 (배치 300: 11,990 rows/s, 현재 방식 12,500) | 지연 없음 | 위와 같음 |

**해석:** 지연이 없을 때의 한계는 DB 삽입 비용(하이퍼테이블, 인덱스 3개, 트리거)이다. 목표 1,000 msg/s의 5~6배라 여유가 크다.

## 2. DB 왕복 지연이 있을 때

| 지표 | 값 | 조건 | 출처 |
| --- | --- | --- | --- |
| 현재 방식 (왕복 3회) | 배치 300에서 **1,508 msg/s** (3,016 rows/s), 배치 p50 196 ms | DB 왕복 지연 방향당 20 ms | [insert-strategies](experiments/phase7-insert-strategies.md) |
| `unnest` 단일 문장 (왕복 1회) | **2,631 msg/s** (1.7배, 배치 300) / **3,941 msg/s** (배치 1,000) | 같은 조건 | 위와 같음 |
| 방향당 100 ms 지연의 처리 용량 | 약 460~540 msg/s (모델 계산·관측 기반 추정, 분리 측정 아님) | TC-06 조건 | [tc06-5min](experiments/phase7-tc06-5min.md) |
| **TC-06 (970 msg/s 5분, 지연 100 ms/방향)** | 291,076건 **누락·중복 0**, 브로커 드롭 0. `max_queued_messages 60000`에서는 누락 45.5% | 큐 200,000 | 위와 같음 |

**해석:** 지연 환경에서는 계산량이 아니라 **왕복 횟수**가 처리량을 정한다. TC-06은 큐 크기 덕에 통과한 것이며(부족분 약 14만 건 < 큐 200,000), 입력이 더 길면 다시 넘친다. 쓰기 경로 개선(`unnest`)은 **적용하지 않았다**(결정: 현재 유지, 큐만 상향).

## 3. 지연(latency)

| 지표 | 값 | 조건 | 출처 |
| --- | --- | --- | --- |
| 수집 지연 `ingest_lag_seconds` p99 | 약 **2.9 s** | 약 3 msg/s 저부하, flush 주기 2 s의 영향 | Phase 2 관측(Prometheus `ingest_lag_seconds`), 별도 실험 문서 없음 |
| 폭주 중 평온한 테넌트의 저장 지연 | p50 **127 ms** / p95 **148 ms** / max 180 ms | 다른 테넌트가 150,000건을 약 10초에 발행, 테넌트별 세션 분리 후 | [tc17-tenant-sessions](experiments/phase7-tc17-tenant-sessions.md) |
| 폭주 종료 후 백로그 소진 | 24 s (150,000건), TC-06은 42.6 s | 위와 같음 / TC-06 조건 | 위와 같음 |
| 경보 지연 | `created_at − triggered_at` 최대 3 ms | **경보 2건뿐. p99를 낼 표본이 아니고 부하 상태는 미측정** | 통합 테스트 TC-08 (`test/integration/alerts_test.go`) |

**해석:** 저부하의 p99 2.9초는 flush 주기(2초)가 지배한다. 부하가 높아 배치가 건수로 차면 지연은 배치 커밋 시간(약 50 ms) 수준이 된다(TC-17 평온한 테넌트의 p95 150 ms가 그 예).

## 4. 메모리·자원

| 지표 | 값 | 조건 | 출처 |
| --- | --- | --- | --- |
| 앱 힙 | 4 → **60 MiB** (증가 56 MiB, 기준 256 MiB) | TC-06 5분, 970 msg/s | [tc06-5min](experiments/phase7-tc06-5min.md) |
| `channel_depth` 최대 | 439 (상한 600) | 위와 같음. DB 중단 TC-02는 317 | [tc06-5min](experiments/phase7-tc06-5min.md), [notes/phase3-test-infra](notes/phase3-test-infra.md) |
| 브로커 큐 메모리 | 큐가 찬 세션 하나당 약 130 MiB (`max_queued_messages 200000`, 메시지당 약 650 B) | | [notes/mosquitto-queue-memory](notes/mosquitto-queue-memory.md) |

CPU 사용률은 측정하지 않았다.

## 5. 조회·저장 효율

| 지표 | 값 | 조건 | 출처 |
| --- | --- | --- | --- |
| 압축 | 저장 용량 **2,803 → 725 MiB (3.9배)**, 행당 약 193 → 50 B | 14,515,200행, 최근 3일 chunk 제외, 합성 데이터 | [aggregates-compression](experiments/phase7-aggregates-compression.md) |
| 전 센서 통계 조회 (14일) | 원본 **1.10 s → 1분 집계 0.19 s (약 6배)**, 압축 후 원본 0.33 s | 센서 30 × 지표 4 | 위와 같음 |
| 센서 1개 시계열 (14일, 1분 버킷) | 원본 176 ms → 집계 107 ms (1.6배) | 위와 같음 | 위와 같음 |
| 집계 테이블 크기 | 323 MiB (압축한 원본 전체의 44%, 집계는 압축하지 않음) | 위와 같음 | 위와 같음 |
| 적재 (서버 측 `generate_series`) | 17,205 rows/s | 트리거·FK·인덱스 포함 | 위와 같음 |
| 테넌트 뷰 조회 (`tenant_id` 재도입 A vs 조인 B) | Q1 센서 1개 1시간 0.32 vs 0.33 ms, Q2 테넌트 24시간 5.3 vs 6.0 ms, Q3 테넌트 7일 행 수 **4.4 vs 26.5 ms (6배)** | 센서 500, 100만 행, 압축 없음, 가로 구조 | [phase6-tenant-id](experiments/phase6-tenant-id.md) |
| 테넌트 RLS vs 뷰 | RLS는 Q3에서 119 ms(뷰 4.8 ms)이고 압축·연속 집계와 비호환이라 제외 | 같은 데이터 | [phase6-rls](experiments/phase6-rls.md) |

## 6. 병목과 한계 (측정 근거 기준)

1. **DB 왕복 지연이 지배 요인이다.** 지연 20 ms에서 처리량이 지연 없음의 약 1/4로 떨어지고(배치 300: 6,250 → 1,508 msg/s), 왕복 1회 방식이 이를 1.7배 회복한다.
2. **지연이 없으면 삽입 비용(인덱스·트리거)이 한계**이고 배치 확대·COPY로는 넘지 못한다. 트리거 제거는 약 30% 여유를 준다(미적용).
3. **백프레셔가 발행 측까지 전달되지 않아** 수집 용량을 넘는 입력은 브로커 큐에 쌓이고, 큐가 넘치면 PUBACK 후에도 유실된다. 큐 상향은 유실 시점을 늦출 뿐이다.
4. 조회는 요약(여러 센서)에서 집계 이득이 크고(약 6배), 센서 1개 시계열은 작다(1.4~1.6배).

## 7. 아직 측정하지 않은 것

- 부하 상태의 **경보 지연 p99**(TC-08), 수집 지연 p99의 **부하별 곡선**
- **수평 확장**(TC-18: 공유 구독 1→2→4→8)과 **지속 처리량·장시간**(TC-10 30분, TC-11 2시간+)
- 보존 정책·집계 압축, CPU 사용률, 실제 센서 값의 압축률
- 일부 조회 이상값(TC-19의 두 건)은 원인 미확인
- 모든 수치는 단일 호스트 WSL2다. 서버급 장비·네트워크 지연이 있는 배치에서는 달라질 수 있다.
