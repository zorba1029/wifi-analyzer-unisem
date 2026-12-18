# analyzer

![시스템 전체 아키텍처](docs/images/architecture-ko.svg)

*시스템 전체 아키텍처 — 이 프로젝트를 강조 표시했다.*

이스탄불 메트로버스 WiFi 승객 흐름 분석 시스템의 마지막 단계이다. collector-stations가 내보낸 두 토픽을 소비하여 역별 시간대 방문 수와 역 간 시간대 이동 수를 계산하고, 감지 원본 로그를 적재하며, MySQL/MariaDB의 결과 테이블을 관리한다.

English: [README.md](README.md)

> **프로젝트 상태.** 이 시스템은 PoC/Trial 목적으로 개발되었으며 상용으로 사용되지는 않았다. WiFi 센서가 감지한 단말 수가 실제 스마트폰 수의 1/2에도 미치지 못했기 때문이다. 분석 알고리즘은 유용했으나 센서가 충분하고 유효한 수준의 데이터를 수집하지 못했다.

## 파이프라인에서의 위치

![시스템에서 이 프로젝트의 위치](docs/images/position-ko.svg)

```
collector-stations ──┬─▶ Kafka B (topic-analyzer-trial)   ──▶ ConsumerActor ×10   ──▶ metro_istanbul: global_dev_tbl,
                     │                                                                station_stats_hourly, flows_stats_hourly
                     └─▶ Kafka B (topic-device-log-trial) ──▶ LogProcessActor ×5  ──▶ ISTB1: ISTB2 (감지 원본 로그)

                          DailyScheduleActor (매시간)  ──▶ 테이블 파티션
                          MonthlyJob (Quartz)          ──▶ station_stats_monthly, flows_stats_monthly
```

### 전체 프로젝트 리스트

이 시스템은 아래와 같이 4개의 프로젝트로 구성되어 있다.

| 순서 | 프로젝트 | 기술 | 역할 | GitHub |
|---|---|---|---|---|
| 1 | http-receiver | Node.js · Express | 센서 이벤트를 HTTP로 수신하여 Kafka에 적재 | [zorba1029/wifi-receiver-unisem](https://github.com/zorba1029/wifi-receiver-unisem) |
| 2 | collector-stations | Scala · Akka · Redis | 레코드를 분해·보강·중복 제거하여 다시 Kafka에 적재 | [zorba1029/wifi-collector-unisem](https://github.com/zorba1029/wifi-collector-unisem) |
| 3 | **analyzer** (이 프로젝트) | Scala · Akka · Quartz | 방문·이동 통계를 계산하여 DB에 저장 | [zorba1029/wifi-analyzer-unisem](https://github.com/zorba1029/wifi-analyzer-unisem) |
| 4 | api-server | Scala · Akka HTTP | 센서 상태 보고를 수신하고 센서-역 매핑을 제공 | [zorba1029/wifi-api-server-unisem](https://github.com/zorba1029/wifi-api-server-unisem) |

데이터는 1 → 2 → 3 순서로 흐르며, 4는 센서 상태 보고와 매핑 제공을 맡는 지원 서버이다.

## 기술 스택

Scala 2.12.6, sbt 1.1.5, Akka 2.5.11, kafka-clients 1.0.0, HikariCP 2.7.5, Quartz 2.2.1, circe 0.9.3, MySQL Connector/J와 MariaDB Connector/J, Logback.

## 처리 내용

### 방문·이동 통계

`global_dev_tbl`에 단말의 당일 상태(마지막 역, 마지막 감지 시각)를 유지한다. 레코드가 들어올 때마다 다음과 같이 처리한다.

| 단말의 당일 상태 | 처리 |
|---|---|
| 당일 기록 없음 | 단말 등록, 해당 역의 해당 시간대 방문 +1 |
| 같은 역, 마지막 감지 후 30분 초과 | 방문 +1, 마지막 감지 시각 갱신 |
| 같은 역, 30분 이내 | 처리 없음 |
| 다른 역 | 새 역 방문 +1, 이동(이전 역 → 새 역) +1, 역과 시각 갱신 |

방문은 `station_stats_hourly`, 이동은 `flows_stats_hourly`에 기록한다. 두 테이블 모두 하루 한 행에 `hour_00`~`hour_23` 열을 둔다.

### 감지 원본 로그

`LogProcessActor`가 레코드를 모았다가 1,000건이 되거나 5초가 지나면 `ISTB1.ISTB2`에 (센서 ID, 단말, RSSI, 시각)을 한 문장으로 INSERT한다.

### 주기 작업

- **매시간:** 세 테이블의 오늘·내일 일 단위 파티션(`pYYYY_MM_DD`)을 생성하고, 모든 역과 역 쌍에 대해 0으로 채운 행을 미리 넣으며, `global_dev_tbl`의 3~4일 지난 파티션을 삭제한다.
- **월간 집계:** 지난달 시간대별 통계를 합산하여 `station_stats_monthly`, `flows_stats_monthly`에 저장한다.

## 설정

`application.conf`의 주요 항목(`analyzer-cloud.conf`는 클라우드 환경용 대체 설정):

| 블록 | 항목 | 의미 |
|---|---|---|
| `analyzer.consumer` | `analyzer_topic`, `analyzer_group` | 통계 토픽과 컨슈머 그룹 |
| `analyzer.consumer` | `device_log_topic`, `device_log_group` | 로그 토픽과 컨슈머 그룹 |
| `analyzer.consumer` | `analyzer_broker_info` | Kafka B 주소 |
| `analyzer.consumer` | `consumer_count`, `device_logger_count` | 액터 풀 크기(10, 5) |
| `analyzer` | `timezone_delta` | 파티션·월간 작업에서 서버 시각에 더할 시간 |
| `AnalyzerMysqlDB.db` | `url`, `user`, `password` | 통계 DB(`metro_istanbul`) |
| `DeviceLogDB.db` | `url`, `user`, `password` | 로그 DB(`ISTB1`) |

## 빌드와 실행

먼저 Kafka 토픽을 생성한다.

```bash
bin/kafka-topics.sh --create --zookeeper localhost:2181 --replication-factor 1 --partitions 5 --topic "topic-analyzer-trial"
```

```bash
bin/kafka-topics.sh --create --zookeeper localhost:2181 --replication-factor 1 --partitions 3 --topic "topic-device-log-trial"
```

`metro_istanbul`의 `STATION` 테이블과 `ISTB1`의 `ISTB2` 테이블은 미리 있어야 한다. 통계 테이블은 자동으로 생성된다.

```bash
sbt assembly
```

```bash
java -Dconfig.file=application.conf -Xmx1g -Dlogback.configurationFile=./logback.xml -cp target/scala-2.12/metrobus-analyzer.jar com.unisem.metrobus.analyzer.MetrobusAnalyzerMain
```

`/tmp/lock_analyzer` 파일 잠금으로 중복 실행을 막는다. 로그는 `logs/analyzer.log`에 기록된다.

## 알려진 문제

- 월간 집계가 현재 5분 주기의 테스트 트리거로 실행된다. 매월 1일 03:05 트리거는 `CronJobScheduler.scala`에 주석 처리되어 있다.
- `station_stats_hourly`와 `flows_stats_hourly`의 파티션은 삭제되지 않고 하루에 하나씩 늘어난다.
- 같은 단말의 레코드가 트랜잭션이나 잠금 없이 서로 다른 액터에서 동시에 처리될 수 있어 방문 수가 중복 계산될 수 있다.
- 로그 일괄 INSERT에서 한 행이라도 실패하면(중복 키, 숫자가 아닌 센서 ID) 최대 1,000건의 묶음 전체가 유실된다.
- SQL이 파티션 이름을 명시하므로 날짜가 오늘·내일 범위를 벗어난 레코드는 SQL 오류로 버려진다.
- 파티션 생성에 실패하면 프로세스가 종료된다.
- `scripts/run-analyzer.sh`에 `java -`가 빠져 있고 JAR 이름이 `assemblyJarName`과 다르다.
- 설정 파일에 DB 비밀번호가 평문으로 들어 있다.

## 더 읽을 문서

[ARCHITECTURE-ko.md](ARCHITECTURE-ko.md): 시스템 전체 구조(1~4절)와 이 프로젝트의 상세(5절). 영문판은 [ARCHITECTURE.md](ARCHITECTURE.md)이다.
