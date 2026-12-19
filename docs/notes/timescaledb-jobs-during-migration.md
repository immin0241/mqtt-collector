# 마이그레이션 중 TimescaleDB 작업과 deadlock

## 현상

CI 통합 테스트가 간헐적으로 실패했다. 실패한 테스트는 실행마다 달랐지만(TC-13, API 인증, 카탈로그 범위, MCP 테넌트 격리) 원인은 모두 같았다.

```
apply 000011_metric_catalog.up.sql: ERROR: deadlock detected (SQLSTATE 40P01)
```

같은 커밋이라도 한 번은 통과하고 한 번은 실패했다(run 46359691489 실패, 46359698530 성공).
로그 끝의 `tools/reconcile [no test files]`는 테스트 파일이 없는 패키지에 대한 안내라 실패와 무관하다.

## 원인

- 정책(`add_continuous_aggregate_policy`, `add_compression_policy`)은 **등록 직후 1~2초 안에 실행된다.**
  실측(TimescaleDB 2.30.2, pg18): 000011이 등록한 압축(1003)·갱신(1004) 작업이 마이그레이션 직후 각 1회 실행되었다.
- 테스트 하네스(`internal/testenv/containers.go`)는 마이그레이션을 쉬지 않고 연달아 적용한다.
  000009가 등록한 `sensor_data_1m` 갱신 작업이 실행 중일 때 000011의 `DROP MATERIALIZED VIEW sensor_data_1m` / `DROP TABLE sensor_data`가 들어오면 잠금 순서가 엇갈려 deadlock이 난다.
- 타이밍 문제라 로컬에서 순차 12회, 병렬 16회 실행으로는 재현되지 않았다. 느린 CI 러너에서만 관측했다.

## 확인한 동작 (실험)

`_timescaledb_functions.stop_background_workers()` 로 현재 DB의 작업 스케줄러를 멈춘 뒤 갱신 정책을 새로 등록했다.

| 시점 | 새 작업 실행 횟수 |
| --- | --- |
| 정지 상태, 등록 6초 후 | 0 (실행 안 됨) |
| `_timescaledb_functions.start_background_workers()` 4초 후 | 1 |

## 조치

테스트 하네스가 마이그레이션 전에 스케줄러를 멈추고, 모두 적용한 뒤 다시 켠다. 테스트 중 정책 동작은 그대로다.

## 남은 위험 (미조치)

compose의 `migrate` 서비스(golang-migrate)가 **빈 DB에 처음** 000001~부터 적용할 때도 같은 경합이 이론상 가능하다. 운영 마이그레이션 경로는 바꾸지 않았다.
이미 000011까지 적용된 DB에는 해당하지 않는다.
