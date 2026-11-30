# 인터페이스 설계서

- 프로젝트: StructWatch (교육용 PoC)
- 작성일: 2026-11-30
- 구현 기준: `fddcb0116e1b9bfc27f391b13dd596dac4b52f06` (master)
- 근거: 마포구 「AI 스마트 IoT 계측센서 안전관리시스템 구축용역」 과업지시서(2026.10), 저장소 소스 및 기존 실험 기록
- 상태: 제출용 초안. 신규 시험 실행 또는 발주기관 검수 결과가 아님.

## MQTT
토픽: `sensors/{tenant_id}/{type}/{id}`, 상태 토픽 suffix `/status`, QoS 1, JSON. 상태는 online/offline retained 및 LWT.
```json
{"sensor_id":101,"seq":42,"time":"2026-10-23T01:02:03Z","tilt_x":0.12,"tilt_y":-0.5,"crack_width":null,"temperature":null}
```
센서 타입은 tilt/crack/env. 센서 식별자는 사전 등록되어야 한다. 단위는 DB metric 카탈로그에서 관리한다. [에뮬레이터 명세](../../mqtt_emulator/README.md).

## REST API
인증: Logto 조직 Bearer JWT. 규칙 쓰기 scope alert-rules:write, 상태 전이 alerts:transition(환경변수로 변경 가능).
| Method | Endpoint | 기능 |
|---|---|---|
| GET | /v1/alert-rules | 조직 규칙 목록 |
| POST | /v1/alert-rules | 규칙 등록 |
| PATCH | /v1/alert-rules/{id} | 규칙 수정 |
| GET | /v1/alerts | 조직 경보 목록 |
| POST | /v1/alerts/{id}/transition | open→in_progress→resolved |
동시 전이는 조건부 UPDATE로 충돌 시 409를 반환한다. 상세 요청/응답은 [OpenAPI](../../internal/api/openapi.yaml).

## MCP
Streamable HTTP /mcp, OAuth 보호 리소스 메타데이터, Logto 토큰 검증, 테넌트별 읽기 전용 DB role.
| 도구 | 입력 | 결과 |
|---|---|---|
| get_daily_summary | date | 상태·측정·경보 요약 |
| list_alerts | date, status, limit | 경보 목록(최대 100) |
| get_sensor_status | 없음 | 센서 상태 및 마지막 수신 |
| get_metric_trend | sensor_id, metric, date | 시간별 추세 |
| whoami | 없음 | 인증 및 테넌트 확인 |
상세 [ADR-0014](../adr/0014-mcp-daily-report.md). 외부 LLM이 보고서를 작성할 수 있도록 구조화 데이터를 제공하며 자체 LLM/RAG 또는 HWPX/PDF 자동 생성은 아니다. 실제 기관 데이터허브 및 기상 API 연동은 미수행.
