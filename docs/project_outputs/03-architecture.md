# 시스템 및 클라우드 설계서

- 프로젝트: StructWatch (교육용 PoC)
- 작성일: 2026-11-30
- 구현 기준: `fddcb0116e1b9bfc27f391b13dd596dac4b52f06` (master)
- 근거: 마포구 「AI 스마트 IoT 계측센서 안전관리시스템 구축용역」 과업지시서(2026.10), 저장소 소스 및 기존 실험 기록
- 상태: 제출용 초안. 신규 시험 실행 또는 발주기관 검수 결과가 아님.

## 시스템 구성
```mermaid
flowchart LR
 E[Python Emulator] -->|MQTT QoS 1| B[Mosquitto]
 B --> C[Go Collection Worker]
 C -->|bounded channel| W[Storage Worker]
 W --> D[(TimescaleDB)]
 W -->|commit then ACK| B
 C --> H[Health and Alert Engine]
 H --> D
 D --> G[Grafana]
 D --> A[Alert REST API]
 D --> M[MCP Server]
 L[Logto] --> G
 L --> A
 L --> M
 C --> P[Prometheus]
 P --> G
```
## 프로그램 구성
| 구성 | 책임 | 소스 |
|---|---|---|
| 수집기 | 파싱·수신시각·테넌트별 구독 | [workers](../../workers/) |
| 저장기 | 채널 600, 배치 300/2초, 재시도·격리 | [db_push_worker.go](../../workers/db_push_worker.go) |
| 상태·경보 | 통신 상태, flatline, 임계치/변화율 | [workers](../../workers/) |
| API/MCP | 별도 프로세스, 권한 검증 및 조회 | [cmd](../../cmd/), [internal](../../internal/) |
| 데이터 | 시계열·집계·압축·격리 | [migrations](../../migrations/) |
| 관측성 | Prometheus와 Grafana | [grafana](../../grafana/), [prometheus](../../prometheus/) |

## 저장 시퀀스
```mermaid
sequenceDiagram
 participant B as Broker
 participant C as Collector
 participant W as Storage
 participant D as Database
 B->>C: QoS 1 delivery
 C->>W: Parse and enqueue
 W->>D: Batch transaction
 alt successful durable write
 D-->>W: Commit
 W-->>B: ACK
 else transient failure
 W->>W: Backoff and retry
 else permanent failure
 W->>D: Split batch and quarantine invalid rows
 D-->>W: Durable storage
 W-->>B: ACK
 end
```
개념 흐름이며 실제 ACK는 MQTT 클라이언트 라이브러리를 통해 전송한다. 메시지당 복수 측정 행을 고려한다. 큐가 초과되면 브로커에서 유실될 수 있다.

## 배포·클라우드
[Compose](../../docker-compose.yml) 및 [데모 오버레이](../../docker-compose.demo.yml), [AWS 런북](../demo-runbook.md), [OCI 런북](../demo-runbook-oci.md)을 기준으로 한다. 단일 호스트 배포이며 DB, MQTT, Prometheus는 데모에서 외부 직접 접근을 제한한다. OCI 제안 사양은 2 OCPU/16GB, 50GB 이상 볼륨이며 실제 OCI 배포 검증은 기록되지 않았다. HA, TLS 종단, 무중단 배포, 자원 확장 및 CSAP는 미검증/범위 제외다.

## 설계 결정
[ADR 0001~0014](../adr/)를 상세 설계 결정 근거로 사용한다. ACK 시점, backpressure, 오류 분류, 종료 시 구독 유지, role 기반 격리, metric 세로 구조, MCP 읽기 전용 정책이 핵심이다.
