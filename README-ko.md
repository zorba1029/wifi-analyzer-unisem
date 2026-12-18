# analyzer

![시스템 전체 아키텍처](docs/images/architecture-ko.svg)

*시스템 전체 아키텍처 — 이 프로젝트를 강조 표시했다.*

이스탄불 메트로버스 WiFi 승객 흐름 분석 시스템의 마지막 단계이다. collector-stations가 내보낸 두 토픽을 소비하여 역별 시간대 방문 수와 역 간 시간대 이동 수를 계산하고, 감지 원본 로그를 적재하며, MySQL/MariaDB의 결과 테이블을 관리한다.

English: [README.md](README.md)

> **프로젝트 상태.** 이 시스템은 PoC/Trial 목적으로 개발되었으며 상용으로 사용되지는 않았다. WiFi 센서가 감지한 단말 수가 실제 스마트폰 수의 1/2에도 미치지 못했기 때문이다. 분석 알고리즘은 유용했으나 센서가 충분하고 유효한 수준의 데이터를 수집하지 못했다.

## 이 프로젝트의 의미

상용화에는 이르지 못했지만, 이 프로젝트는 개발자로서 나에게 매우 의미 있는 작업이었다. **동시성 모델로서의 액터(Akka)**, **함수형 프로그래밍(Scala)**, **Kafka를 사용한 분산 데이터 처리**라는 세 가지를 바탕으로, 4개의 프로그램으로 이루어진 하나의 시스템 전체를 처음부터 끝까지 혼자서 설계하고 구현했기 때문이다.

### 프로세스 안의 동시성: 액터

Scala로 작성한 세 프로그램에서는 책임 하나하나를 액터 클래스로 나누어 설계하고 구현했다. 액터는 자신의 상태를 혼자 소유하고 다른 액터와는 메시지로만 통신하므로, 잠금 없이 동시성을 다룰 수 있다.

여기에 더해 일부 컨슈머는 같은 액터를 여러 개 동시에 생성하여 실행한다. collector의 `ConsumerActor` 10개, analyzer의 `ConsumerActor` 10개와 `LogProcessActor` 5개가 그렇다. 각 액터는 자신만의 Kafka 컨슈머를 하나씩 가지고 같은 컨슈머 그룹에 속하므로, Kafka가 토픽의 파티션을 액터들에게 나누어 주고 액터들은 서로 간섭 없이 병렬로 처리한다.

### 프로세스 사이의 동시성: Kafka

같은 생각을 프로그램 사이로 넓혔다. 주 데이터 경로의 프로그램들은 서로를 직접 호출하지 않는다. 앞 단계는 토픽에 메시지를 남기고, 뒤 단계는 그 토픽을 읽는 것으로만 협력한다. 그래서 각 프로그램은 따로 실행하고, 따로 멈추고, 따로 늘릴 수 있다. 여러 애플리케이션이 Kafka를 사이에 두고 함께 일하는 모습은, 마치 하나의 액터 시스템 안에서 액터들이 동작하는 것과 같다.

### 액터 모델과 Kafka 모델의 유사성

이 시스템을 만들면서, 우연하게도 액터 모델과 Kafka 모델이 매우 비슷하다는 것을 알게 되었다.

| 액터 모델 (Akka) | Kafka 모델 |
|---|---|
| 액터 | 애플리케이션(컨슈머) |
| 메일박스 | 토픽의 파티션 |
| 메시지 | 레코드 |
| 같은 액터 여러 개를 묶은 라우터 풀 | 컨슈머 그룹 |
| 액터는 메시지를 한 번에 하나씩 처리한다 | 한 파티션은 그룹 안의 한 컨슈머만 순서대로 읽는다 |
| 상태를 공유하지 않고 메시지로만 통신한다 | 프로그램끼리 직접 호출하지 않고 토픽으로만 통신한다 |
| 보내는 쪽은 받는 액터가 어디에 있는지 몰라도 된다 | 프로듀서는 누가, 몇 개의 프로그램이 읽는지 몰라도 된다 |

두 모델이 닮은 것은 둘 다 "상태를 공유하지 않고, 비동기 메시지로만 협력한다"는 같은 원리 위에 서 있기 때문일 것이다. 차이도 있다. 액터의 메일박스는 한 프로세스의 메모리 안에 있고 읽으면 사라지지만, Kafka의 토픽은 디스크에 남는 로그여서 다시 읽을 수 있고 프로세스와 장비의 경계를 넘는다. 다시 말해 Kafka는 액터 모델의 생각을 프로세스 밖, 시스템 전체로 넓혀 준다.

나는 Kafka를 이용한 프로그램이 개발자의 프로그래밍 패러다임을 바꾸는 매우 큰 구조적·설계적 변화라고 생각한다. 프로그램을 함수 호출과 요청-응답으로 엮던 방식에서, 메시지의 흐름을 가운데 두고 독립된 프로그램들이 협력하는 방식으로 설계의 출발점이 바뀌기 때문이다. 이 프로젝트는 그 변화를 액터와 Kafka 양쪽에서 직접 설계하고 구현해 본 기록이다.

### 이 프로젝트에서는

`ConsumerActor` 10개와 `LogProcessActor` 5개가 서로 다른 토픽과 컨슈머 그룹을 맡아, 한 프로세스 안에서 두 개의 흐름을 독립적으로 병렬 처리한다. 주기 작업도 같은 방식이다. `DailyScheduleActor`는 타이머가 보내는 메시지를 받아 파티션 관리를 수행한다. 시스템 전체에서 이 프로그램은 메시지 흐름의 마지막 단계로, 앞 단계가 남긴 메시지만 읽어 최종 결과를 만든다.

### 코드에 쓰인 함수형 프로그래밍

- Kafka 레코드, 걸러낸 레코드, DB 행이 서로 다른 불변 `case class`이다.
- 디코딩할 수 없는 레코드는 예외가 아니라 `Either`(`Left`)이며, 로그만 남기고 건너뛴다.
- "오늘 이 디바이스의 행이 없음"은 `Option`이고, 방문·이동 규칙은 `Some` / `None`에 대한 패턴 매칭 하나에서 시작한다.
- DB를 다루는 코드 자체는 명령형 JDBC이다.
- 명령형으로 남은 부분은 Scala로 다시 개발하기 전, Java로 작성한 첫 버전의 레거시이다.

상세와 코드는 [ARCHITECTURE-ko.md](ARCHITECTURE-ko.md) 5.10절에 있다.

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

## 액터 구성

![analyzer 액터 구조](docs/images/actors-ko.svg)

| 단위 | 개수 | 역할 |
|---|---|---|
| `ConsumerActor` | `consumer_count`(10) | 통계 경로: 방문·이동 규칙 적용 |
| `LogProcessActor` | `device_logger_count`(5) | 로그 경로: 원시 검지 로그 벌크 저장 |
| `DailyScheduleActor` | 1 | 파티션 관리, 1시간마다 |
| `MonthlyJob` | 1 | 월간 집계. 액터가 아니라 Quartz 잡 |

`ConsumerActor`와 `LogProcessActor`는 각각 `RoundRobinPool`이며, 액터마다 `KafkaConsumer`를 하나씩 가진다.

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

### 시스템 전체 실행 순서

다음 순서로 시작한다: Kafka A·B와 토픽 → Redis → MySQL/MariaDB와 사전 테이블 → api-server → collector-stations → analyzer → http-receiver. 순서의 이유, 토픽별로 필요한 파티션 수, 시험 요청 예시는 [ARCHITECTURE-ko.md](ARCHITECTURE-ko.md) 4.3절에 있다. 이 순서는 코드를 근거로 정리한 것이며 실행해 확인하지는 않았다.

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

[ARCHITECTURE-ko.md](ARCHITECTURE-ko.md): 시스템 전체 구조(1~4절)와 이 프로젝트의 상세(5절). 영문판은 [ARCHITECTURE.md](ARCHITECTURE.md)이다. 4.3절에 시스템 전체 실행 절차, 5.9절에 데이터 형식, 5.10절에 코드에 쓰인 함수형 프로그래밍 기법이 있다.
