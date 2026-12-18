# Istanbul Metrobus Wi-Fi Passenger-Flow Analysis System — Architecture and Data Flow

한국어: [ARCHITECTURE-ko.md](ARCHITECTURE-ko.md)

![System overview](docs/images/architecture.svg)

- Reader: myself, the developer of this system. This is a record for understanding again later what I implemented in 2018
- Purpose: to understand the responsibility boundaries of the four programs and how data flows between them
- Level: design level (components, interfaces, processing rules). For configuration values and code details, see each project's source
- Layout: sections 1–4 describe the whole system (identical to `ARCHITECTURE.md` in the parent directory); section 5 describes the project in this directory (`analyzer`) in detail
- Basis: written by reading the source code and configuration files as of 2026-12-18. Nothing here was confirmed by running the programs

## Project background

This project was developed as a PoC/trial and was never used commercially. The Wi-Fi data that the sensors collected from nearby smartphones covered fewer than half of the smartphones actually present. The algorithm that computes visits and flows was useful, but the Wi-Fi sensors could not collect data at a sufficient and valid level.

The project was first started in Java, in a hurry. Later, when there was more time, it was developed again in Scala. For that reason some Java-style code remains in the Scala sources as a legacy: `null` checks, exception handling with `try`/`catch`, and imperative JDBC code. The parts added later, such as JSON decoding into `Either` and message fields declared as `Option`, are closer to idiomatic Scala.

## 1. Summary

The system collects the devices (MAC addresses) detected by Wi-Fi sensors installed at Metrobus stations, computes the number of visitors per station per hour and the number of movements between stations, and stores the results in a database. Data flows in one direction: `sensor → http-receiver → Kafka → collector → Kafka → analyzer → DB`.

Two things found in the code differ from the earlier understanding.

1. **The api-server is not a result-query API for a web UI.** It is an internal support server that receives sensor status reports (`/StatusReport`, `/StatusMessage`) and provides the sensor-to-station mapping to the collector (`/StationLayoutInfo`, `/StationIdNameList`). It has no endpoint that reads the statistics tables. The web UI is presumably a different program, not among these four projects, that reads the database directly.
2. **The collector's statistics-path filter compared the sensor type against `gate`/`platform`.** The `SENSOR` table in the database uses `T`/`P`, so no data reached the statistics path. This was changed to `T`/`P` on 2026-12-18 (section 4.2).

## 2. Overall structure

```
 Wi-Fi sensor
   │ HTTP POST
   ▼
┌──────────────────────┐   /StatusReport, /StatusMessage,      ┌──────────────────────┐
│ http-receiver        │   /StationLayoutInfo (proxy)          │ api-server           │
│ Node.js/Express :8080│ ────────────────────────────────────▶ │ Akka HTTP :9000      │
└──────────┬───────────┘                                       └───┬──────────────▲───┘
           │ /EventReceiver                                        │ read/write   │ mapping query
           ▼                                                       ▼              │ every 10 min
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
 global_dev_tbl               ISTB2 (raw device-detection log)
 station_stats_hourly/monthly
 flows_stats_hourly/monthly
```

| Program | Technology | Input | Output | Responsibility |
|---|---|---|---|---|
| http-receiver | Node.js, Express, kafka-node | Sensor HTTP POST | Kafka A | Entry point for sensors. Attaches the receive time and produces to Kafka; forwards status-related requests to the api-server |
| collector-stations | Scala, Akka, Redis (Jedis) | Kafka A, api-server | Kafka B (2 topics) | Splits per-sensor batch messages into per-device records, attaches station information, removes duplicates |
| analyzer | Scala, Akka, Quartz, HikariCP | Kafka B | MySQL/MariaDB | Computes visit and flow statistics, stores the raw log, manages table partitions, runs the monthly aggregation |
| api-server | Scala, Akka HTTP | HTTP | MySQL/MariaDB | Records sensor status and replies with sensor settings; provides the sensor-to-station mapping |

The Kafka brokers are separated into one for collection (A, port 9092) and one for analysis (B, port 9093). The collector and the analyzer prevent duplicate instances with file locks on `/tmp/lock_collector` and `/tmp/lock_analyzer` respectively.

## 3. Data flow

### 3.1 Sensor → http-receiver → Kafka A

A sensor sends JSON with `POST /EventReceiver`. The http-receiver reads `SSID` (sensor ID), `EVENTS` (device list) and `version` from the body, produces the following to `topic-wifi-data-trial`, and immediately replies `{status: 'ok'}` regardless of the Kafka send result.

```json
{ "sensorID": "2804", "datetime": "<receive time, epoch ms>", "events": [ { "MAC": "...", "RSSI": -59, "DSSTATUS": 1 } ], "version": "S200-S" }
```

`datetime` is not a time sent by the sensor; it is the server receive time plus `timezone_delta` hours. Every later stage treats this value as local time. No authentication or input validation is performed.

### 3.2 collector: split, enrich, de-duplicate

`ConsumerActor` (10 instances in the same consumer group) reads each message and splits it into one `DeviceRecord` per device. Using the mapping refreshed from the api-server every 10 minutes, it looks up the sensor type, station ID and station name from the sensor ID and attaches them. Messages from sensors not in the mapping, and messages whose version is not `S200-S`, are discarded.

```json
{ "sensorID": "2804", "sensorType": "P", "stationID": "28", "stationName": "Florya", "deviceID": "<MAC or hash>", "power": -20, "dsStatus": 1, "datetime": "2018-09-03 11:43:45" }
```

The split records leave through two paths.

| Path | Actors | Condition to pass | Target topic |
|---|---|---|---|
| Statistics path | `ProducerActor` + `DoubleRedisHandler` | The same device is detected at the same station by both a gate sensor and a platform sensor within 5 minutes; only the second detection is sent | `topic-analyzer-trial` |
| Log path | `StationPassengerCounterActor` → `PassengerCountAggregateActor` | The sensor type is `P` or `T`, the record is less than 30 minutes old, and the station–device pair is seen for the first time within 10 seconds (Redis) and within the current 30-second aggregation window (memory) | `topic-device-log-trial` |

The statistics-path condition exists to exclude devices that merely pass by a station and to count only devices that actually entered it. The Redis keys have the forms `gate##station#device`, `platform##station#device` and `p_count##station#device`.

### 3.3 analyzer: statistics and log storage

**Statistics path (`ConsumerActor` ×10).** `global_dev_tbl` keeps each device's state for the day (last station, last detection time). Every incoming record is handled by the following rules.

| Device state for the day | Action |
|---|---|
| No record today | Register the device; visit +1 for that station in that hour |
| Same station, more than 30 minutes since the last detection | Visit +1 for that station; update the last detection time |
| Same station, within 30 minutes | Nothing |
| Different station | Visit +1 for the new station; flow +1 (previous station → new station); update the device's station and time |

Visits are recorded in `station_stats_hourly` and flows in `flows_stats_hourly`. Both tables have one row per day with columns `hour_00` to `hour_23`, and the column for the hour is incremented by one.

**Log path (`LogProcessActor` ×5).** Records are buffered in memory and bulk-inserted into `ISTB1.ISTB2` as (sensor ID, device, RSSI, time) when 1,000 records have accumulated or 5 seconds have passed.

**Scheduled jobs.**

- Every hour (`DailyScheduleActor`): creates today's and tomorrow's daily partitions for the three tables, and pre-inserts zero-filled rows into the statistics tables based on the `STATION` list. For `global_dev_tbl` it drops partitions that are 3–4 days old.
- Monthly aggregation (`MonthlyJob`, Quartz): sums last month's hourly statistics and stores them in `station_stats_monthly` and `flows_stats_monthly`. The trigger is currently set to a 5-minute test schedule; the trigger for the 1st of each month is commented out.

### 3.4 api-server and the sensor status path

Sensors also send status reports to the http-receiver's address, and the http-receiver proxies them to the api-server (port 9000).

| Endpoint | Caller | Behavior |
|---|---|---|
| `POST /StatusReport` | Sensor (via proxy) | Writes to `statusReport` (deleting rows older than one hour), updates the last report time, IP and detection count in `SensorStatus`, and replies with that sensor's reporting interval (`ReportInt`) and minimum RSSI (`PowerMin`) |
| `POST /StatusMessage` | Sensor (via proxy) | Only logs the body and replies `ok` |
| `GET /StationLayoutInfo` | collector | List of (sensor ID, sensor type, station ID) from the `SENSOR` table |
| `GET /StationIdNameList` | collector | List of (station ID, station name) from the `STATION` table |

Through the `/StatusReport` reply, the values in the `SensorStatus` table remotely control each sensor's reporting interval and sensitivity threshold.

## 4. Storage and points to verify

### 4.1 Database tables

| DB | Table | Written by | Content |
|---|---|---|---|
| metro_istanbul | `SENSOR`, `STATION` | (managed externally) | Sensor-to-station mapping, station names. Read by the api-server and the analyzer |
| metro_istanbul | `SensorStatus`, `statusReport` | api-server | Sensor settings and status; status reports of the last hour |
| metro_istanbul | `global_dev_tbl` | analyzer | Each device's state for the day. Daily partitions, kept for about 3 days |
| metro_istanbul | `station_stats_hourly`, `flows_stats_hourly` | analyzer | Visits per station, flows between stations. Daily partitions |
| metro_istanbul | `station_stats_monthly`, `flows_stats_monthly` | analyzer | Monthly totals |
| ISTB1 | `ISTB2` | analyzer | Raw device-detection log |

### 4.2 Inconsistencies between code and configuration

1. **Sensor type values did not match.** The api-server returns `T`/`P` from `SENSOR.SensorType` as they are, and the collector's `ConsumerActor` also branches on `P`/`T`. However, `DoubleRedisHandler` handled only `gate`/`platform` and returned `false` for anything else, so no record left for `topic-analyzer-trial`. It was changed to `T` (gate) / `P` (platform) on 2026-12-18 (**resolved**; not built or run). The Redis key prefixes (`gate##`, `platform##`) were left unchanged.
2. **Time correction is scattered across several places.** The http-receiver (`timezone_delta`), the collector (`adjust_sensor_time_delta`, `debug_timezone_delta`), and the analyzer and api-server (`timezone_delta`) each add hours to the server's local time. The values in the repository (-6, 0, -6, 0, -6) appear to be for a development machine in Korea; if the server time zone changes, all of them must be adjusted again. In particular, the collector's 30-minute filter discards every log-path record when this value is off.
3. **The configurations point at different targets.** In the repository defaults, the http-receiver and the collector point at the database on `192.168.0.181:3306`, while the analyzer and the api-server point at `211.43.12.68:3307`. The http-receiver and the collector do not use the database in the active code, so this does not affect behavior.
4. **Unused code in the http-receiver.** Of the 1,843 lines in `wifi.data.controller.js`, only about 280 belong to this system; the rest are query functions from another project (PacketCyber) that are not wired to the router.
5. **The configuration files contain database account passwords in plain text.** They need to be separated out before the repository is shared.

### 4.3 Running the whole system

The order below follows from what each program needs when it starts. It is derived from the code and configuration and has not been run.

| Step | What to start or prepare | Reason |
|---|---|---|
| 1 | Kafka A (:9092) with `topic-wifi-data-trial`; Kafka B (:9093) with `topic-analyzer-trial` and `topic-device-log-trial` | Every consuming actor owns one `KafkaConsumer`, so a topic needs at least as many partitions as its actor pool (10, 10 and 5 respectively) for every actor to receive work |
| 2 | Redis (localhost) | Duplicate detection in the collector |
| 3 | MySQL/MariaDB: `SENSOR`, `STATION`, `SensorStatus`, `statusReport` in `metro_istanbul`; `ISTB2` in `ISTB1` | No program creates these tables. The statistics tables are created by the analyzer |
| 4 | api-server (:9000) | The collector discards every message while it has no sensor-to-station mapping |
| 5 | collector-stations | Needs steps 1, 2 and 4 |
| 6 | analyzer | Needs steps 1 and 3. It does not depend on the collector at start-up |
| 7 | http-receiver (:8080) | Started last, so that sensor events are accepted only when the later stages are ready |

The topic-creation commands in the analyzer README create `topic-analyzer-trial` with 5 partitions and `topic-device-log-trial` with 3. With those values only 5 of the 10 `ConsumerActor`s and 3 of the 5 `LogProcessActor`s are assigned a partition.

A test request to the entry point looks like this.

```bash
curl -X POST http://localhost:8080/EventReceiver -H 'Content-Type: application/json' -d '{"SSID":"2804","EVENTS":[{"MAC":"AA:BB:CC:DD:EE:FF","RSSI":-59,"DSSTATUS":1}],"version":"S200-S"}'
```

- The sensor ID (`SSID`) must exist in the `SENSOR` table; otherwise the collector discards the message.
- Log path: if the sensor type is `P` or `T`, the record is inserted into `ISTB1.ISTB2` within about 5 seconds.
- Statistics path: the same MAC must be reported by a `T` sensor and a `P` sensor of the same station within 5 minutes. The second request then increases `station_stats_hourly`.
- If the time corrections in section 4.2 do not match the server time zone, the log path discards every record.

## 5. This project in detail: analyzer

The analyzer consumes the two topics of Kafka B and stores the final results in the database. Within one process it does four things: statistics computation, raw-log storage, table-partition management and monthly aggregation.

### 5.1 Source layout

| File | Role |
|---|---|
| `MetrobusAnalyzerMain.scala` | Entry point. File lock, initialization of the two DB pools, start of `ConsumerContainer` |
| `ConsumerContainer.scala` | Creates the schedulers and actors and manages the shutdown order |
| `InstanceChecker.scala` | File lock on `/tmp/lock_analyzer`; prints the configuration at start-up |
| `ConsumerActor.scala` | Statistics path. Consumes `topic-analyzer-trial` and updates visit and flow statistics |
| `LogProcessActor.scala` | Log path. Consumes `topic-device-log-trial` and bulk-inserts |
| `scheduler/DailyScheduleActor.scala` | Runs partition management every hour |
| `scheduler/*PartitionManager.scala` | Per-table creation, partition add/drop, initial rows |
| `cronjob/CronJobScheduler.scala`, `MonthlyJob.scala`, `MonthlyStatsDBI.scala` | Quartz monthly aggregation |
| `db/DBDataSource.scala` | Pool for `metro_istanbul` (configuration block `AnalyzerMysqlDB`) |
| `db/DeviceLogDBSource.scala` | Pool for `ISTB1` (configuration block `DeviceLogDB`) |

### 5.2 Execution units

![analyzer actor structure](docs/images/actors.svg)

```
 Kafka B (:9093)                       analyzer process (Akka ActorSystem)                        MySQL/MariaDB

 topic-analyzer-trial    ── poll ──▶  ConsumerActor (×10)       ── visit +1, flow +1 ─────▶  metro_istanbul
                                                                                                global_dev_tbl
 Akka scheduler (1 h)    ─────────▶  DailyScheduleActor (×1)    ── add/drop partitions ───▶    station_stats_hourly
                                                                                                flows_stats_hourly

 topic-device-log-trial  ── poll ──▶  LogProcessActor (×5)      ── bulk INSERT ───────────▶  ISTB1.ISTB2

 Quartz cron (5 min)     ─────────▶  MonthlyJob (×1, Quartz job) ── last month's totals ──▶  metro_istanbul
                                                                                                station_stats_monthly
                                                                                                flows_stats_monthly
```

`ConsumerActor` and `LogProcessActor` are each a `RoundRobinPool`, and every actor in a pool owns one `KafkaConsumer`. `MonthlyJob` is a Quartz job, not an actor.

| Unit | Count | Schedule | Target |
|---|---|---|---|
| `ConsumerActor` | `consumer_count` = 10 | Continuous | `global_dev_tbl`, `station_stats_hourly`, `flows_stats_hourly` |
| `LogProcessActor` | `device_logger_count` = 5 | Continuous, flush every 5 seconds | `ISTB1.ISTB2` |
| `DailyScheduleActor` | 1 | Immediately at start, then every hour | Partitions of the three tables above |
| `MonthlyJob` (Quartz) | 1 | Currently every 5 minutes (test setting) | `station_stats_monthly`, `flows_stats_monthly` |

### 5.3 Statistics path (`ConsumerActor`)

After decoding a message into `DeviceRecord`, only the sensor ID, station ID, device ID and time are used. For each record one DB connection is borrowed and the following is done.

1. Look up the device in the **partition for the record's date** in `global_dev_tbl`. Because partitions are per day, a device's state is reset when the date changes.
2. Act according to the lookup result.

| Lookup result | SQL executed |
|---|---|
| Not found | INSERT into `global_dev_tbl` → `hour_HH` +1 in `station_stats_hourly` |
| Same station, more than 30 minutes since the last detection | `station_stats_hourly` +1 → update `last_datetime` in `global_dev_tbl` |
| Same station, within 30 minutes | None |
| Different station | `station_stats_hourly` +1 → `flows_stats_hourly` (previous station → new station) +1 → update `last_datetime` and `station_id` in `global_dev_tbl` |

3. If an UPDATE on a statistics table affects 0 rows (there is no row for that station or station pair for the day), INSERT a zero-filled row and retry the UPDATE.

The 30-minute threshold is the constant `TIME_DELTA_MINUTES`. It makes a device that stays at the same station count as a visit only once per 30 minutes.

### 5.4 Log path (`LogProcessActor`)

Messages are decoded into `DeviceLogRecord` and accumulated in an in-memory list. When there are 1,000 records, or when the 5-second timer fires, they are stored with a single statement `INSERT INTO ISTB2 (SensorId, Mac, Rssi, TimeNow) VALUES (...), (...)`. If a count-triggered insert has just happened, the next timer tick is skipped once.

### 5.5 Scheduled jobs

**Partition management.** All three tables use `RANGE COLUMNS` partitioning on a date column, with partition names of the form `pYYYY_MM_DD`. Every hour the following is done.

| Table | Partition column | Created | Initial rows | Dropped |
|---|---|---|---|---|
| `global_dev_tbl` | `start_date` | Today, tomorrow | None | Partitions of 3 and 4 days ago |
| `station_stats_hourly` | `stat_date` | Today, tomorrow | A zero-filled row per station in `STATION` | None |
| `flows_stats_hourly` | `stat_date` | Today, tomorrow | A zero-filled row for every pair of different stations (1,892 rows a day for 44 stations) | None |

A table that does not exist is created; if adding a partition fails, the process exits with `System.exit(-1)`. "Today" is computed by adding `analyzer.timezone_delta` hours to the current server time.

**Monthly aggregation.** The two monthly tables are created at start-up (`CREATE TABLE IF NOT EXISTS`). `MonthlyJob` computes last month's totals of `hour_00`–`hour_23` per station and per station pair and UPDATEs or INSERTs them into the monthly tables. The trigger for the 1st of each month at 03:05 (`0 5 3 1 * ?`) is commented out; the 5-minute test trigger (`0 0/5 * * * ?`) is currently active.

**Shutdown.** The shutdown hook closes the schedule actor → the two consumer pools → Quartz → the two DB pools → the actor system, in that order.

### 5.6 Configuration

| Block | Key | Meaning | Value in the repository |
|---|---|---|---|
| `analyzer.consumer` | `analyzer_topic`, `analyzer_group` | Statistics-path topic and group | `topic-analyzer-trial`, `group-analyzer-trial` |
| `analyzer.consumer` | `device_log_topic`, `device_log_group` | Log-path topic and group | `topic-device-log-trial`, `group-device-log-trial` |
| `analyzer.consumer` | `analyzer_broker_info` | Kafka B address | port 9093 |
| `analyzer.consumer` | `consumer_count`, `device_logger_count` | Actor pool sizes | 10, 5 |
| `analyzer` | `timezone_delta` | Correction of the current time for partition and monthly jobs (hours) | 0 |
| `AnalyzerMysqlDB.db` | `url`, `user`, `password` | Statistics DB (`metro_istanbul`) | port 3307 |
| `DeviceLogDB.db` | `url`, `user`, `password` | Log DB (`ISTB1`) | port 3306 |

The `analyzer.DB` block and the `mysqlSlick` block are not read by the code. `analyzer-cloud.conf` is an alternative configuration for the cloud environment.

### 5.7 Build and run

```bash
sbt assembly
```

```bash
java -Dconfig.file=application.conf -Xmx1g -Dlogback.configurationFile=./logback.xml -cp target/scala-2.12/metrobus-analyzer.jar com.unisem.metrobus.analyzer.MetrobusAnalyzerMain
```

The topic-creation commands and prerequisites are in `README.md`. The `STATION` table is not created by this program and must exist beforehand.

### 5.8 Points to note

1. **The monthly-aggregation trigger is the 5-minute test schedule.** The result is overwritten with the same values, so there is no consistency problem, but all of last month is summed again every 5 minutes.
2. **Partitions of the statistics tables are never dropped.** `station_stats_hourly` and `flows_stats_hourly` grow by one partition per day.
3. **Records of the same device can be processed at the same time by different `ConsumerActor`s.** The logic is read-then-update without a transaction or lock, so in that case a visit can be counted twice.
4. **If a single row of a bulk log INSERT fails, the whole batch is discarded.** The primary key of `ISTB2` is (SensorId, Mac, TimeNow), so one duplicate, or one non-numeric sensor ID, loses up to 1,000 records.
5. The lookup and the INSERT name `PARTITION (pYYYY_MM_DD)` explicitly, so a record whose date is outside today/tomorrow (time-correction error, late arrival) is discarded with an SQL error.
6. `scripts/run-analyzer.sh` reads `nohup Dconfig.file=...`, with `java -` missing, and its JAR name also differs from `assemblyJarName` (`metrobus-analyzer.jar`).

### 5.9 Data formats

**Input.** Both topics carry the JSON form of the collector's `DeviceRecord`. The statistics path decodes it into `DeviceRecord` (without `stationName`, which is ignored) and the log path into `DeviceLogRecord`.

```scala
case class DeviceRecord(sensorID: String, sensorType: String, stationID: String, deviceID: String,
                        power: Int, dsStatus: Int, datetime: String)
case class DeviceLogRecord(sensorID: String, sensorType: String, stationID: String, stationName: Option[String] = None,
                           deviceID: String, power: Int, dsStatus: Int, datetime: String)
```

**Tables created by the analyzer** (`metro_istanbul`; the three daily tables are also partitioned by `RANGE COLUMNS` on their date column).

```sql
CREATE TABLE global_dev_tbl (
  dev_id         VARCHAR(40) NOT NULL,   -- device ID
  start_date     DATE        NOT NULL,   -- day of the record (partition column)
  last_datetime  DATETIME    NOT NULL,   -- last detection time
  station_id     VARCHAR(32) NOT NULL,   -- last station
  PRIMARY KEY (dev_id, start_date)
) ENGINE=InnoDB;

CREATE TABLE station_stats_hourly (
  station_id  VARCHAR(32) NOT NULL,
  stat_date   DATE        NOT NULL,      -- partition column
  hour_00 … hour_23  INT NULL DEFAULT 0,   -- 24 columns, one per hour
  PRIMARY KEY (station_id, stat_date)
) ENGINE=InnoDB;

CREATE TABLE flows_stats_hourly (
  src_station_id  VARCHAR(32) NOT NULL,
  dst_station_id  VARCHAR(32) NOT NULL,
  stat_date       DATE        NOT NULL,  -- partition column
  hour_00 … hour_23  INT NULL DEFAULT 0,   -- 24 columns, one per hour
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

**Table that must already exist** (`ISTB1.ISTB2`, from the comment in `LogProcessActor.scala`).

| Column | Type | Key | Filled from |
|---|---|---|---|
| `SensorId` | `int(3)` | Primary | `sensorID` |
| `Mac` | `varchar(32)` | Primary | `deviceID` |
| `Rssi` | `tinyint(3)` | | `power` |
| `TimeNow` | `datetime` | Primary | `datetime` |

### 5.10 Functional programming in the code

| Technique | Where | What it does |
|---|---|---|
| Immutable `case class`es for messages and rows | `messages/Messages.scala`, `common/DBRecords.scala` | Kafka records (`DeviceRecord`), filtered records (`FilteredDeviceRecord`) and database rows (`DBDeviceRecord`) are separate immutable types |
| `Either` for failure | `decode[DeviceRecord](body) match { case Right(..) / case Left(..) }` | A record that cannot be decoded is logged and skipped without an exception |
| `Option` for "no row" | `getDBRecord(conn, record): Option[DBDeviceRecord]` | The rule table of section 5.3 starts as one pattern match on `Some(dbRecord)` / `None` |
| Pattern matching in `receive` | `ConsumerActor`, `LogProcessActor`, `DailyScheduleActor` | Each actor is a function from a message to an action |

```scala
// ConsumerActor: the first branch of the visit / flow rules
getDBRecord(conn, record) match {
  case Some(dbRecord) => // same station or different station -> update statistics
  case None           => // first detection today -> register the device, visit +1
}
```

The snippet is condensed from the code. The database code itself is imperative JDBC — prepared statements, an early `return` in `getDBRecord`, and a mutable buffer of log records in `LogProcessActor` — and the read-then-update sequence is not wrapped in a transaction (section 5.8, item 3).

**Why these parts remain.** They are a legacy of the first version, which was written in Java before the project was developed again in Scala (see "Project background"). The code was converted step by step, so the newer a part is, the more functional its style. A comment in `Messages.scala`, "2018/5/25, modified DeviceRecord class to case class", records one step of that conversion.
