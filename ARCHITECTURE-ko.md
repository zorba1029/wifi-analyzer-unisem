# 이스탄불 메트로버스 WiFi 승객 흐름 분석 시스템 — 전체 구조와 데이터 흐름

English: [ARCHITECTURE.md](ARCHITECTURE.md)

![시스템 전체 구성도](docs/images/architecture-ko.svg)

- 독자: 이 시스템을 개발한 본인. 2018년에 구현한 내용을 나중에 다시 파악하기 위한 기록이다
- 용도: 4개 프로그램의 책임 경계와 데이터 흐름을 파악한다
- 수준: 설계 수준(구성 요소, 인터페이스, 처리 규칙). 설정값과 코드 상세는 각 프로젝트의 소스를 참조한다
- 구성: 1~4절은 시스템 전체 설명(상위 디렉토리 `ARCHITECTURE-ko.md`와 동일), 5절은 이 디렉토리의 프로젝트(`analyzer`) 상세이다
- 근거: 2026-12-18 기준 소스 코드와 설정 파일을 읽어 정리했다. 프로그램을 실행해 확인한 내용은 아니다

## 프로젝트 배경

이 프로젝트는 PoC/Trial 목적으로 개발되었으며 상용으로 사용되지는 않았다. 센서가 수집한 주변 스마트폰의 WiFi 데이터가 실제 스마트폰 수의 1/2에도 미치지 못했기 때문이다. 방문·이동을 계산하는 알고리즘은 유용했으나, WiFi 센서가 충분하고 유효한 수준의 데이터를 수집하지 못했다.

이 프로젝트는 처음에 Java로 급하게 시작했고, 이후 여유가 생겼을 때 Scala로 다시 개발했다. 그래서 Scala 소스에는 Java 방식의 코드가 레거시로 남아 있다. `null` 검사, `try`/`catch`를 사용한 예외 처리, 명령형 JDBC 코드가 그렇다. 나중에 추가한 부분, 예를 들어 JSON을 `Either`로 디코딩하는 코드와 `Option`으로 선언한 메시지 필드는 Scala다운 방식에 더 가깝다.

## 1. 요약

이 시스템은 메트로버스 역에 설치된 WiFi 센서가 감지한 단말(MAC)을 수집하여, 역별 시간대별 방문자 수와 역 간 이동량을 계산해 DB에 저장한다. 데이터는 `센서 → http-receiver → Kafka → collector → Kafka → analyzer → DB` 순서로 한 방향으로 흐른다.

코드에서 확인한 내용 중 기존 이해와 다른 점이 두 가지 있다.

1. **api-server는 웹 화면용 결과 조회 API가 아니다.** 센서 상태 보고를 받고(`/StatusReport`, `/StatusMessage`), collector에 센서-역 매핑 정보를 제공하는(`/StationLayoutInfo`, `/StationIdNameList`) 내부 지원 서버이다. 통계 테이블을 조회하는 엔드포인트는 없다. 웹 화면은 이 4개 프로젝트에 포함되지 않은 다른 프로그램이 DB를 직접 읽는 것으로 추정된다.
2. **collector의 통계 경로 필터가 센서 유형을 `gate`/`platform`으로 비교하고 있었다.** DB의 `SENSOR` 테이블은 `T`/`P`를 사용하므로 통계 경로에 데이터가 전달되지 않는 상태였고, 2026-12-18에 `T`/`P` 기준으로 수정했다(4.2절).

## 2. 전체 구성

```
 WiFi 센서
   │ HTTP POST
   ▼
┌──────────────────────┐   /StatusReport, /StatusMessage,      ┌──────────────────────┐
│ http-receiver        │   /StationLayoutInfo (프록시)          │ api-server           │
│ Node.js/Express :8080│ ────────────────────────────────────▶ │ Akka HTTP :9000      │
└──────────┬───────────┘                                       └───┬──────────────▲───┘
           │ /EventReceiver                                        │ 읽기/쓰기     │ 10분마다
           ▼                                                       ▼              │ 매핑 조회
   Kafka A (:9092)                                          metro_istanbul DB     │
   topic-wifi-data-trial                                    (SENSOR, STATION,     │
           │                                                 SensorStatus,        │
           ▼                                                 statusReport)        │
┌──────────────────────┐                                                          │
│ collector-stations   │ ─────────────────────────────────────────────────────────┘
│ Scala/Akka + Redis   │
└──────┬─────────┬─────┘
       │         │
       ▼         ▼
   Kafka B (:9093)
   topic-analyzer-trial      topic-device-log-trial
       │                              │
       ▼                              ▼
┌─────────────────────────────────────────────┐
│ analyzer (Scala/Akka + Quartz)              │
│  ConsumerActor ×10      LogProcessActor ×5  │
└──────┬──────────────────────────┬───────────┘
       ▼                          ▼
 metro_istanbul DB            ISTB1 DB
 global_dev_tbl               ISTB2 (단말 감지 원본 로그)
 station_stats_hourly/monthly
 flows_stats_hourly/monthly
```

| 프로그램 | 기술 | 입력 | 출력 | 책임 |
|---|---|---|---|---|
| http-receiver | Node.js, Express, kafka-node | 센서 HTTP POST | Kafka A | 센서 수신 창구. 수신 시각을 붙여 Kafka에 적재하고, 상태 관련 요청은 api-server로 전달 |
| collector-stations | Scala, Akka, Redis(Jedis) | Kafka A, api-server | Kafka B (2개 토픽) | 센서 묶음 메시지를 단말 단위 레코드로 분해하고, 역 정보를 붙이고, 중복을 제거 |
| analyzer | Scala, Akka, Quartz, HikariCP | Kafka B | MySQL/MariaDB | 방문·이동 통계 계산, 원본 로그 적재, 테이블 파티션 관리, 월간 집계 |
| api-server | Scala, Akka HTTP | HTTP | MySQL/MariaDB | 센서 상태 기록 및 센서 설정값 응답, 센서-역 매핑 제공 |

Kafka 브로커는 수집용(A, 포트 9092)과 분석용(B, 포트 9093)으로 분리되어 있다. collector와 analyzer는 각각 `/tmp/lock_collector`, `/tmp/lock_analyzer` 파일 잠금으로 중복 실행을 막는다.

## 3. 데이터 흐름

### 3.1 센서 → http-receiver → Kafka A

센서는 `POST /EventReceiver`로 JSON을 보낸다. http-receiver는 본문의 `SSID`(센서 ID), `EVENTS`(단말 목록), `version`을 읽어 다음 형태로 `topic-wifi-data-trial`에 적재하고, Kafka 전송 결과와 무관하게 즉시 `{status: 'ok'}`를 응답한다.

```json
{ "sensorID": "2804", "datetime": "<수신 시각 epoch ms>", "events": [ { "MAC": "...", "RSSI": -59, "DSSTATUS": 1 } ], "version": "S200-S" }
```

`datetime`은 센서가 보낸 시각이 아니라 서버 수신 시각에 `timezone_delta` 시간을 더한 값이다. 이후 모든 단계는 이 시각을 현지 시각으로 간주한다. 인증이나 입력 검증은 수행하지 않는다.

### 3.2 collector: 분해, 보강, 중복 제거

`ConsumerActor`(10개, 같은 컨슈머 그룹)가 메시지를 읽어 단말 하나당 `DeviceRecord` 하나로 분해한다. 이때 api-server에서 10분마다 갱신하는 매핑으로 센서 ID에서 센서 유형, 역 ID, 역 이름을 찾아 붙인다. 매핑에 없는 센서의 메시지와 `S200-S`가 아닌 버전의 메시지는 버린다.

```json
{ "sensorID": "2804", "sensorType": "P", "stationID": "28", "stationName": "Florya", "deviceID": "<MAC 또는 해시>", "power": -20, "dsStatus": 1, "datetime": "2018-09-03 11:43:45" }
```

분해된 레코드는 두 경로로 나간다.

| 경로 | 담당 액터 | 통과 조건 | 대상 토픽 |
|---|---|---|---|
| 통계 경로 | `ProducerActor` + `DoubleRedisHandler` | 같은 역에서 같은 단말이 5분 이내에 게이트 센서와 플랫폼 센서 양쪽에 감지되었을 때, 두 번째 감지 1건 | `topic-analyzer-trial` |
| 로그 경로 | `StationPassengerCounterActor` → `PassengerCountAggregateActor` | 센서 유형이 `P` 또는 `T`이고, 최근 30분 이내 레코드이며, 같은 역·단말 조합이 10초 이내(Redis)와 현재 30초 집계 구간(메모리) 안에서 처음일 때 | `topic-device-log-trial` |

통계 경로의 조건은 역을 지나가기만 한 단말을 제외하고 실제로 역에 진입한 단말만 세기 위한 것이다. Redis 키는 `gate##역#단말`, `platform##역#단말`, `p_count##역#단말` 형식이다.

### 3.3 analyzer: 통계 계산과 로그 적재

**통계 경로 (`ConsumerActor` ×10).** `global_dev_tbl`에 단말의 당일 상태(마지막 역, 마지막 감지 시각)를 유지하며, 레코드가 들어올 때마다 다음 규칙으로 처리한다.

| 단말의 당일 상태 | 처리 |
|---|---|
| 당일 기록 없음 | 단말 등록, 해당 역의 해당 시간대 방문 +1 |
| 같은 역, 마지막 감지 후 30분 초과 | 해당 역 방문 +1, 마지막 감지 시각 갱신 |
| 같은 역, 30분 이내 | 처리 없음 |
| 다른 역 | 새 역 방문 +1, 이동(이전 역 → 새 역) +1, 단말의 역과 시각 갱신 |

방문은 `station_stats_hourly`, 이동은 `flows_stats_hourly`에 기록한다. 두 테이블 모두 하루 한 행에 `hour_00`~`hour_23` 열을 두고 해당 시간 열을 1씩 증가시키는 구조이다.

**로그 경로 (`LogProcessActor` ×5).** 레코드를 메모리에 모았다가 1,000건이 되거나 5초가 지나면 `ISTB1.ISTB2` 테이블에 (센서 ID, 단말, RSSI, 시각)을 일괄 INSERT한다.

**주기 작업.**

- 매시간(`DailyScheduleActor`): 세 테이블의 오늘·내일 일 단위 파티션을 생성하고, 통계 테이블에는 `STATION` 목록 기준으로 0으로 채운 행을 미리 넣는다. `global_dev_tbl`은 3~4일 지난 파티션을 삭제한다.
- 월간 집계(`MonthlyJob`, Quartz): 지난달 시간대별 통계를 합산해 `station_stats_monthly`, `flows_stats_monthly`에 저장한다. 현재 트리거는 테스트용 5분 주기로 설정되어 있고, 매월 1일 실행 트리거는 주석 처리되어 있다.

### 3.4 api-server와 센서 상태 경로

센서는 http-receiver의 주소로 상태 보고도 보내며, http-receiver는 이를 api-server(포트 9000)로 프록시한다.

| 엔드포인트 | 호출자 | 동작 |
|---|---|---|
| `POST /StatusReport` | 센서 (프록시 경유) | `statusReport`에 기록(1시간 지난 행 삭제), `SensorStatus`의 최종 보고 시각·IP·감지 수 갱신, 해당 센서의 보고 주기(`ReportInt`)와 최소 RSSI(`PowerMin`)를 응답 |
| `POST /StatusMessage` | 센서 (프록시 경유) | 로그만 남기고 `ok` 응답 |
| `GET /StationLayoutInfo` | collector | `SENSOR` 테이블의 (센서 ID, 센서 유형, 역 ID) 목록 |
| `GET /StationIdNameList` | collector | `STATION` 테이블의 (역 ID, 역 이름) 목록 |

`/StatusReport` 응답을 통해 DB의 `SensorStatus` 값으로 센서의 보고 주기와 감도 임계값을 원격 조정하는 구조이다.

## 4. 저장소와 확인이 필요한 사항

### 4.1 DB 테이블

| DB | 테이블 | 쓰는 쪽 | 내용 |
|---|---|---|---|
| metro_istanbul | `SENSOR`, `STATION` | (외부 관리) | 센서-역 매핑, 역 이름. api-server와 analyzer가 읽음 |
| metro_istanbul | `SensorStatus`, `statusReport` | api-server | 센서 설정·상태, 최근 1시간 상태 보고 |
| metro_istanbul | `global_dev_tbl` | analyzer | 단말의 당일 상태. 일 단위 파티션, 약 3일 보관 |
| metro_istanbul | `station_stats_hourly`, `flows_stats_hourly` | analyzer | 역별 방문, 역 간 이동. 일 단위 파티션 |
| metro_istanbul | `station_stats_monthly`, `flows_stats_monthly` | analyzer | 월간 합계 |
| ISTB1 | `ISTB2` | analyzer | 단말 감지 원본 로그 |

### 4.2 코드와 설정의 불일치

1. **센서 유형 값 불일치.** api-server는 `SENSOR.SensorType`의 `T`/`P`를 그대로 내려주고 collector의 `ConsumerActor`도 `P`/`T`로 분기한다. 그러나 `DoubleRedisHandler`는 `gate`/`platform`만 처리하고 그 외에는 `false`를 반환하여, `topic-analyzer-trial`로 나가는 레코드가 없는 상태였다. 2026-12-18에 `T`(게이트)/`P`(플랫폼) 기준으로 수정했다(**해결됨**, 빌드와 실행 검증은 하지 않음). Redis 키 접두어(`gate##`, `platform##`)는 그대로 유지했다.
2. **시각 보정이 여러 곳에 분산.** http-receiver(`timezone_delta`), collector(`adjust_sensor_time_delta`, `debug_timezone_delta`), analyzer·api-server(`timezone_delta`)가 각각 서버 로컬 시각에 시간을 더하는 방식이다. 저장소의 값(-6, 0, -6, 0, -6)은 한국 개발 장비 기준으로 보이며, 서버 시간대가 바뀌면 모두 다시 맞춰야 한다. 특히 collector의 30분 필터는 이 값이 어긋나면 로그 경로 레코드를 전부 버린다.
3. **설정 대상이 서로 다름.** 저장소의 기본 설정에서 http-receiver와 collector는 `192.168.0.181:3306`의 DB를, analyzer와 api-server는 `211.43.12.68:3307`의 DB를 가리킨다. http-receiver와 collector는 현재 활성 코드에서 DB를 사용하지 않으므로 동작에는 영향이 없다.
4. **http-receiver의 미사용 코드.** `wifi.data.controller.js` 1,843줄 중 약 280줄만 이 시스템의 코드이고, 나머지는 다른 프로젝트(PacketCyber)의 조회 함수로 라우터에 연결되어 있지 않다.
5. **설정 파일에 DB 계정 비밀번호가 평문으로 포함되어 있다.** 저장소를 공유하기 전에 분리가 필요하다.

### 4.3 시스템 전체 실행 절차

아래 순서는 각 프로그램이 시작할 때 필요로 하는 것에서 정해진다. 코드와 설정을 근거로 정리한 것이며 실제로 실행해 확인하지는 않았다.

| 순서 | 시작하거나 준비할 것 | 이유 |
|---|---|---|
| 1 | Kafka A(:9092)와 `topic-wifi-data-trial`, Kafka B(:9093)와 `topic-analyzer-trial`, `topic-device-log-trial` | 소비하는 액터마다 `KafkaConsumer`를 하나씩 가지므로, 모든 액터가 일을 받으려면 토픽의 파티션 수가 액터 풀 크기(각각 10, 10, 5) 이상이어야 한다 |
| 2 | Redis(localhost) | collector의 중복 판정에 사용한다 |
| 3 | MySQL/MariaDB: `metro_istanbul`의 `SENSOR`, `STATION`, `SensorStatus`, `statusReport`, `ISTB1`의 `ISTB2` | 이 테이블들은 어느 프로그램도 생성하지 않는다. 통계 테이블은 analyzer가 생성한다 |
| 4 | api-server(:9000) | collector는 센서-역 매핑이 없는 동안 모든 메시지를 버린다 |
| 5 | collector-stations | 1, 2, 4가 필요하다 |
| 6 | analyzer | 1, 3이 필요하다. 시작 시점에 collector에 의존하지 않는다 |
| 7 | http-receiver(:8080) | 뒤 단계가 준비된 뒤에 센서 이벤트를 받도록 마지막에 시작한다 |

analyzer README의 토픽 생성 명령은 `topic-analyzer-trial`을 파티션 5개, `topic-device-log-trial`을 파티션 3개로 만든다. 이 값으로는 `ConsumerActor` 10개 중 5개, `LogProcessActor` 5개 중 3개만 파티션을 배정받는다.

입구에 보내는 시험 요청은 다음과 같다.

```bash
curl -X POST http://localhost:8080/EventReceiver -H 'Content-Type: application/json' -d '{"SSID":"2804","EVENTS":[{"MAC":"AA:BB:CC:DD:EE:FF","RSSI":-59,"DSSTATUS":1}],"version":"S200-S"}'
```

- 센서 ID(`SSID`)가 `SENSOR` 테이블에 있어야 한다. 없으면 collector가 메시지를 버린다.
- 로그 경로: 센서 종별이 `P` 또는 `T`이면 약 5초 안에 `ISTB1.ISTB2`에 레코드가 들어간다.
- 통계 경로: 같은 MAC을 같은 역의 `T` 센서와 `P` 센서가 5분 안에 각각 보고해야 한다. 두 번째 요청에서 `station_stats_hourly`가 증가한다.
- 4.2절의 시간 보정 값이 서버 시간대와 맞지 않으면 로그 경로의 레코드가 모두 버려진다.

## 5. 이 프로젝트 상세: analyzer

analyzer는 Kafka B의 두 토픽을 소비해 최종 결과를 DB에 저장한다. 하나의 프로세스 안에서 통계 계산, 원본 로그 적재, 테이블 파티션 관리, 월간 집계의 네 가지 일을 수행한다.

### 5.1 소스 구성

| 파일 | 역할 |
|---|---|
| `MetrobusAnalyzerMain.scala` | 진입점. 파일 잠금, 두 DB 풀 초기화, `ConsumerContainer` 시작 |
| `ConsumerContainer.scala` | 스케줄러와 액터 생성, 종료 순서 관리 |
| `InstanceChecker.scala` | `/tmp/lock_analyzer` 파일 잠금, 시작 시 설정 출력 |
| `ConsumerActor.scala` | 통계 경로. `topic-analyzer-trial` 소비, 방문·이동 통계 갱신 |
| `LogProcessActor.scala` | 로그 경로. `topic-device-log-trial` 소비, 일괄 INSERT |
| `scheduler/DailyScheduleActor.scala` | 1시간 주기로 파티션 관리 실행 |
| `scheduler/*PartitionManager.scala` | 테이블별 생성, 파티션 추가·삭제, 초기 행 삽입 |
| `cronjob/CronJobScheduler.scala`, `MonthlyJob.scala`, `MonthlyStatsDBI.scala` | Quartz 월간 집계 |
| `db/DBDataSource.scala` | `metro_istanbul` 풀(설정 블록 `AnalyzerMysqlDB`) |
| `db/DeviceLogDBSource.scala` | `ISTB1` 풀(설정 블록 `DeviceLogDB`) |

### 5.2 실행 단위

![analyzer 액터 구조](docs/images/actors-ko.svg)

```
 Kafka B (:9093)                       analyzer 프로세스 (Akka ActorSystem)                       MySQL/MariaDB

 topic-analyzer-trial    ── poll ──▶  ConsumerActor (×10)       ── 방문 +1, 이동 +1 ──────▶  metro_istanbul
                                                                                                global_dev_tbl
 Akka 스케줄러 (1시간)   ─────────▶  DailyScheduleActor (×1)    ── 파티션 추가·삭제 ──────▶    station_stats_hourly
                                                                                                flows_stats_hourly

 topic-device-log-trial  ── poll ──▶  LogProcessActor (×5)      ── 벌크 INSERT ───────────▶  ISTB1.ISTB2

 Quartz cron (5분)       ─────────▶  MonthlyJob (×1, Quartz 잡)  ── 지난달 합계 ──────────▶  metro_istanbul
                                                                                                station_stats_monthly
                                                                                                flows_stats_monthly
```

`ConsumerActor`와 `LogProcessActor`는 각각 `RoundRobinPool`이며, 풀 안의 액터마다 `KafkaConsumer`를 하나씩 가진다. `MonthlyJob`은 액터가 아니라 Quartz 잡이다.

| 단위 | 개수 | 주기 | 대상 |
|---|---|---|---|
| `ConsumerActor` | `consumer_count` = 10 | 상시 | `global_dev_tbl`, `station_stats_hourly`, `flows_stats_hourly` |
| `LogProcessActor` | `device_logger_count` = 5 | 상시, 5초마다 플러시 | `ISTB1.ISTB2` |
| `DailyScheduleActor` | 1 | 시작 즉시, 이후 1시간 | 위 세 테이블의 파티션 |
| `MonthlyJob` (Quartz) | 1 | 현재 5분(테스트 설정) | `station_stats_monthly`, `flows_stats_monthly` |

### 5.3 통계 경로 (`ConsumerActor`)

메시지를 `DeviceRecord`로 디코딩한 뒤 센서 ID, 역 ID, 단말 ID, 시각만 사용한다. 레코드 하나당 DB 커넥션을 하나 빌려 다음을 수행한다.

1. `global_dev_tbl`의 **레코드 날짜 파티션**에서 단말을 조회한다. 파티션이 날짜 단위이므로 단말 상태는 날짜가 바뀌면 초기화된다.
2. 조회 결과에 따라 처리한다.

| 조회 결과 | 수행하는 SQL |
|---|---|
| 없음 | `global_dev_tbl` INSERT → `station_stats_hourly`의 `hour_HH` +1 |
| 같은 역, 마지막 감지 후 30분 초과 | `station_stats_hourly` +1 → `global_dev_tbl`의 `last_datetime` 갱신 |
| 같은 역, 30분 이내 | 없음 |
| 다른 역 | `station_stats_hourly` +1 → `flows_stats_hourly`(이전 역 → 새 역) +1 → `global_dev_tbl`의 `last_datetime`, `station_id` 갱신 |

3. 통계 테이블 UPDATE가 0행이면(해당 역 또는 역 쌍의 당일 행이 없음) 0으로 채운 행을 INSERT한 뒤 UPDATE를 다시 시도한다.

30분 기준은 `TIME_DELTA_MINUTES` 상수이다. 같은 역에 머무는 단말을 30분에 한 번만 방문으로 세기 위한 값이다.

### 5.4 로그 경로 (`LogProcessActor`)

메시지를 `DeviceLogRecord`로 디코딩해 메모리 목록에 쌓고, 1,000건이 되거나 5초 타이머가 오면 `INSERT INTO ISTB2 (SensorId, Mac, Rssi, TimeNow) VALUES (...), (...)` 한 문장으로 적재한다. 직전에 건수 기준으로 적재했으면 다음 타이머 한 번은 건너뛴다.

### 5.5 주기 작업

**파티션 관리.** 세 테이블 모두 날짜 열 기준 `RANGE COLUMNS` 파티션이며 파티션 이름은 `pYYYY_MM_DD`이다. 매시간 다음을 수행한다.

| 테이블 | 파티션 열 | 생성 | 초기 행 | 삭제 |
|---|---|---|---|---|
| `global_dev_tbl` | `start_date` | 오늘, 내일 | 없음 | 3일 전, 4일 전 파티션 |
| `station_stats_hourly` | `stat_date` | 오늘, 내일 | `STATION`의 역마다 0으로 채운 행 | 없음 |
| `flows_stats_hourly` | `stat_date` | 오늘, 내일 | 서로 다른 모든 역 쌍마다 0으로 채운 행(44개 역이면 하루 1,892행) | 없음 |

테이블이 없으면 생성하고, 파티션 추가에 실패하면 `System.exit(-1)`로 프로세스를 종료한다. "오늘"은 서버 현재 시각에 `analyzer.timezone_delta` 시간을 더해 계산한다.

**월간 집계.** 시작 시 두 월간 테이블을 생성한다(`CREATE TABLE IF NOT EXISTS`). `MonthlyJob`은 지난달의 `hour_00`~`hour_23` 합계를 역별, 역 쌍별로 구해 월간 테이블에 UPDATE 또는 INSERT한다. 매월 1일 03:05 트리거(`0 5 3 1 * ?`)는 주석 처리되어 있고, 현재는 5분 주기 테스트 트리거(`0 0/5 * * * ?`)가 활성 상태이다.

**종료.** 종료 훅에서 스케줄 액터 → 두 컨슈머 풀 → Quartz → 두 DB 풀 → 액터 시스템 순으로 닫는다.

### 5.6 설정

| 블록 | 항목 | 의미 | 저장소 값 |
|---|---|---|---|
| `analyzer.consumer` | `analyzer_topic`, `analyzer_group` | 통계 경로 토픽과 그룹 | `topic-analyzer-trial`, `group-analyzer-trial` |
| `analyzer.consumer` | `device_log_topic`, `device_log_group` | 로그 경로 토픽과 그룹 | `topic-device-log-trial`, `group-device-log-trial` |
| `analyzer.consumer` | `analyzer_broker_info` | Kafka B 주소 | 포트 9093 |
| `analyzer.consumer` | `consumer_count`, `device_logger_count` | 액터 풀 크기 | 10, 5 |
| `analyzer` | `timezone_delta` | 파티션·월간 작업의 현재 시각 보정(시간) | 0 |
| `AnalyzerMysqlDB.db` | `url`, `user`, `password` | 통계 DB(`metro_istanbul`) | 포트 3307 |
| `DeviceLogDB.db` | `url`, `user`, `password` | 로그 DB(`ISTB1`) | 포트 3306 |

`analyzer.DB` 블록과 `mysqlSlick` 블록은 코드에서 읽지 않는다. `analyzer-cloud.conf`는 클라우드 환경용 대체 설정이다.

### 5.7 빌드와 실행

```bash
sbt assembly
```

```bash
java -Dconfig.file=application.conf -Xmx1g -Dlogback.configurationFile=./logback.xml -cp target/scala-2.12/metrobus-analyzer.jar com.unisem.metrobus.analyzer.MetrobusAnalyzerMain
```

토픽 생성 명령과 사전 요구사항은 `README.md`에 있다. `STATION` 테이블은 이 프로그램이 만들지 않으므로 미리 있어야 한다.

### 5.8 주의 사항

1. **월간 집계 트리거가 테스트용 5분 주기이다.** 결과는 같은 값으로 덮어쓰므로 정합성 문제는 없지만 5분마다 지난달 전체를 다시 합산한다.
2. **통계 테이블은 파티션을 삭제하지 않는다.** `station_stats_hourly`와 `flows_stats_hourly`는 하루에 하나씩 파티션이 계속 늘어난다.
3. **같은 단말의 레코드가 서로 다른 `ConsumerActor`에서 동시에 처리될 수 있다.** 조회 후 갱신하는 구조이고 트랜잭션이나 잠금이 없어, 이 경우 방문 수가 중복 계산될 수 있다.
4. **로그 일괄 INSERT는 한 건이라도 실패하면 묶음 전체가 버려진다.** `ISTB2`의 기본 키가 (SensorId, Mac, TimeNow)이므로 중복 한 건, 또는 숫자가 아닌 센서 ID 한 건으로 최대 1,000건이 유실된다.
5. 조회와 INSERT가 `PARTITION (pYYYY_MM_DD)`를 명시하므로, 레코드 날짜가 오늘·내일 범위를 벗어나면(시각 보정 오류, 지연 도착) SQL 오류로 버려진다.
6. `scripts/run-analyzer.sh`는 `nohup Dconfig.file=...`로 되어 있어 `java -`가 빠져 있고, JAR 이름도 `assemblyJarName`(`metrobus-analyzer.jar`)과 다르다.

### 5.9 데이터 형식

**입력.** 두 토픽 모두 collector의 `DeviceRecord`를 JSON으로 실어 보낸다. 통계 경로는 이를 `DeviceRecord`로(`stationName`은 없으며 무시된다), 로그 경로는 `DeviceLogRecord`로 디코딩한다.

```scala
case class DeviceRecord(sensorID: String, sensorType: String, stationID: String, deviceID: String,
                        power: Int, dsStatus: Int, datetime: String)
case class DeviceLogRecord(sensorID: String, sensorType: String, stationID: String, stationName: Option[String] = None,
                           deviceID: String, power: Int, dsStatus: Int, datetime: String)
```

**analyzer가 생성하는 테이블** (`metro_istanbul`. 일 단위 테이블 세 개는 날짜 컬럼 기준 `RANGE COLUMNS` 파티션도 가진다).

```sql
CREATE TABLE global_dev_tbl (
  dev_id         VARCHAR(40) NOT NULL,   -- 디바이스 ID
  start_date     DATE        NOT NULL,   -- 레코드의 날짜 (파티션 컬럼)
  last_datetime  DATETIME    NOT NULL,   -- 마지막 검지 시각
  station_id     VARCHAR(32) NOT NULL,   -- 마지막 역
  PRIMARY KEY (dev_id, start_date)
) ENGINE=InnoDB;

CREATE TABLE station_stats_hourly (
  station_id  VARCHAR(32) NOT NULL,
  stat_date   DATE        NOT NULL,      -- 파티션 컬럼
  hour_00 … hour_23  INT NULL DEFAULT 0,   -- 시간대별 24개 컬럼
  PRIMARY KEY (station_id, stat_date)
) ENGINE=InnoDB;

CREATE TABLE flows_stats_hourly (
  src_station_id  VARCHAR(32) NOT NULL,
  dst_station_id  VARCHAR(32) NOT NULL,
  stat_date       DATE        NOT NULL,  -- 파티션 컬럼
  hour_00 … hour_23  INT NULL DEFAULT 0,   -- 시간대별 24개 컬럼
  PRIMARY KEY (src_station_id, dst_station_id, stat_date)
) ENGINE=InnoDB;

CREATE TABLE station_stats_monthly (
  station_id  VARCHAR(32) NOT NULL,
  stat_date   DATE        NOT NULL,
  count       INT NULL DEFAULT 0,
  PRIMARY KEY (station_id, stat_date)
) ENGINE=InnoDB;

CREATE TABLE flows_stats_monthly (
  src_station_id  VARCHAR(32) NOT NULL,
  dst_station_id  VARCHAR(32) NOT NULL,
  stat_date       DATE        NOT NULL,
  count           INT NULL DEFAULT 0,
  PRIMARY KEY (src_station_id, dst_station_id, stat_date)
) ENGINE=InnoDB;
```

**미리 있어야 하는 테이블** (`ISTB1.ISTB2`, `LogProcessActor.scala`의 주석 기준).

| 컬럼 | 타입 | 키 | 채우는 값 |
|---|---|---|---|
| `SensorId` | `int(3)` | 기본 키 | `sensorID` |
| `Mac` | `varchar(32)` | 기본 키 | `deviceID` |
| `Rssi` | `tinyint(3)` | | `power` |
| `TimeNow` | `datetime` | 기본 키 | `datetime` |

### 5.10 코드에 쓰인 함수형 프로그래밍

| 기법 | 위치 | 역할 |
|---|---|---|
| 메시지와 행을 불변 `case class`로 표현 | `messages/Messages.scala`, `common/DBRecords.scala` | Kafka 레코드(`DeviceRecord`), 걸러낸 레코드(`FilteredDeviceRecord`), DB 행(`DBDeviceRecord`)이 서로 다른 불변 타입이다 |
| 실패를 `Either`로 표현 | `decode[DeviceRecord](body) match { case Right(..) / case Left(..) }` | 디코딩할 수 없는 레코드는 예외 없이 로그만 남기고 건너뛴다 |
| "행 없음"을 `Option`으로 표현 | `getDBRecord(conn, record): Option[DBDeviceRecord]` | 5.3절의 규칙 표는 `Some(dbRecord)` / `None`에 대한 패턴 매칭 하나에서 시작한다 |
| `receive`의 패턴 매칭 | `ConsumerActor`, `LogProcessActor`, `DailyScheduleActor` | 각 액터는 메시지를 받아 동작을 정하는 함수이다 |

```scala
// ConsumerActor: 방문·이동 규칙의 첫 분기
getDBRecord(conn, record) match {
  case Some(dbRecord) => // 같은 역 또는 다른 역 -> 통계 갱신
  case None           => // 오늘 첫 검지 -> 디바이스 등록, 방문 +1
}
```

위 코드는 실제 코드를 줄여 쓴 것이다. DB를 다루는 코드 자체는 명령형 JDBC이다. PreparedStatement를 직접 쓰고, `getDBRecord`에는 조기 `return`이 있으며, `LogProcessActor`는 로그 레코드를 변경 가능한 버퍼에 모은다. 조회 후 갱신하는 순서도 트랜잭션으로 묶여 있지 않다(5.8절 3번).

**이런 부분이 남은 이유.** 이 프로젝트를 Scala로 다시 개발하기 전, Java로 작성한 첫 버전의 레거시이다("프로젝트 배경" 참조). 코드를 단계적으로 옮겼기 때문에, 나중에 작성한 부분일수록 함수형에 가깝다. `Messages.scala`의 주석 "2018/5/25, modified DeviceRecord class to case class"는 그 전환의 한 단계를 기록한 것이다.
