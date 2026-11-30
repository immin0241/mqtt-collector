# 데이터 표준·DB·메타데이터 설계서

- 프로젝트: StructWatch (교육용 PoC)
- 작성일: 2026-11-30
- 구현 기준: `fddcb0116e1b9bfc27f391b13dd596dac4b52f06` (master)
- 근거: 마포구 「AI 스마트 IoT 계측센서 안전관리시스템 구축용역」 과업지시서(2026.10), 저장소 소스 및 기존 실험 기록
- 상태: 제출용 초안. 신규 시험 실행 또는 발주기관 검수 결과가 아님.

## 핵심 논리 ERD
```mermaid
erDiagram
 TENANT ||--o{ SENSOR : owns
 TENANT ||--o{ TENANT_ROLE : maps
 SENSOR ||--o{ SENSOR_DATA : measures
 METRIC ||--o{ SENSOR_DATA : describes
 SENSOR ||--o| SENSOR_STATUS : current
 SENSOR ||--o{ SENSOR_EVENT : history
```
시설은 sensor.facility_id로 식별하며 독립 시설 CRUD/시설 테이블 구현을 주장하지 않는다. 전체 물리 스키마의 기준은 [순차 마이그레이션](../../migrations/)이다. 아래는 핵심 수집 모델이며 모든 부가 테이블·뷰의 전수 정의는 아니다.

| 테이블 | 주요 필드 | 의미 |
|---|---|---|
| tenant | id, idp_org_id, name | 조직과 테넌트 매핑 |
| sensor | id, tenant_id, facility_id, sensor_type, vendor, expected_interval_ms | 센서 대장 |
| tenant_role | role_name, tenant_id | DB 세션 사용자 매핑 |
| metric | id, name, unit, min_value, max_value | 측정 항목 표준 |
| sensor_data | time, tenant_id, sensor_id, seq, metric_id, value, received_at | 원본 정규화 측정 |
| sensor_data_1m | bucket, sensor_id, metric_id, value_avg/min/max, sample_count, seq_min/max | 1분 집계 |
| sensor_status, sensor_event | 상태 스냅샷 및 상태 이벤트 | 통신·고장 이력 |
| sensor_data_rejected | 오류 격리 | 정상 측정과 구분 |

### sensor_data 물리 정의 (migration 000011)
| 컬럼 | 자료형 | 제약/설명 |
|---|---|---|
| time | TIMESTAMPTZ | NOT NULL, 계측시각 |
| tenant_id | INT | NOT NULL, 센서에서 트리거 채움 |
| sensor_id | INT | NOT NULL, 복합 FK 일부 |
| seq | BIGINT | NOT NULL, 메시지 시퀀스 |
| metric_id | SMALLINT | NOT NULL, metric FK |
| value | DOUBLE PRECISION | NOT NULL |
| received_at | TIMESTAMPTZ | NOT NULL, 수신시각 |

UNIQUE(sensor_id, seq, metric_id, time), FK(sensor_id, tenant_id), 인덱스(tenant_id, sensor_id, time DESC). 1일 chunk, 3일 지난 원본 압축, 1분 연속 집계. 지연 데이터 정책은 migration 000009 및 이후 000011의 재생성 내용을 함께 확인한다. 보존기간 자동 삭제 정책은 검증되지 않았다.

## 측정 데이터 사전
| 이름 | 단위 | 허용 범위 |
|---|---|---|
| tilt_x | ° | -30 ~ 30 |
| tilt_y | ° | -30 ~ 30 |
| crack_width | mm | 0 ~ 50 |
| temperature | °C | -40 ~ 85 |

범위는 migration 000012의 개발 기본값이며 시설물 안전기준이 아니다. 기울기 메시지는 측정 행 두 개로 펼쳐진다. 정규화 기준은 ADR-0012/0013과 MQTT 명세다. README의 이전 3컬럼 중복 키 설명보다 최종 migration의 4컬럼 키를 우선한다.

## 데이터 품질 및 이관
형식·FK·범위 오류를 격리하고 PUBACK 발행 로그와 저장 데이터의 정합성을 대조한다. 침묵으로 발생한 seq 공백은 발행 로그에 없으면 누락으로 취급하지 않는다. 제조사 B 포맷은 현재 격리되며 실제 제조사 어댑터는 미구현이다. 실제 전수대장·공공 표준사전·과거 이관은 미수행. migration 000011은 기존 측정·집계·격리 데이터를 폐기하는 변경이므로 운영 이관으로 간주할 수 없다. 실행 전 백업이 필요하다.
