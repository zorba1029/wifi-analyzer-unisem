# analyzer

![Overall system architecture](docs/images/architecture.svg)

*Overall system architecture — this project is highlighted.*

Final stage of the Istanbul Metrobus Wi-Fi passenger-flow system. It consumes the two topics produced by collector-stations, computes hourly visit counts per station and hourly flow counts between stations, stores the raw detection log, and maintains the result tables in MySQL/MariaDB.

한국어: [README-ko.md](README-ko.md)

> **Project status.** This system was built as a PoC/trial and was never used commercially. The Wi-Fi sensors detected fewer than half of the smartphones actually present, so although the analysis algorithm was useful, the sensors could not collect enough valid data.

## Position in the pipeline

![Position of this project in the system](docs/images/position.svg)

```
collector-stations ──┬─▶ Kafka B (topic-analyzer-trial)   ──▶ ConsumerActor ×10   ──▶ metro_istanbul: global_dev_tbl,
                     │                                                                station_stats_hourly, flows_stats_hourly
                     └─▶ Kafka B (topic-device-log-trial) ──▶ LogProcessActor ×5  ──▶ ISTB1: ISTB2 (raw detection log)

                          DailyScheduleActor (hourly)  ──▶ table partitions
                          MonthlyJob (Quartz)          ──▶ station_stats_monthly, flows_stats_monthly
```

### All projects

The system consists of the following four projects.

| # | Project | Technology | Role | GitHub |
|---|---|---|---|---|
| 1 | http-receiver | Node.js · Express | Receives sensor events over HTTP and produces them to Kafka | [zorba1029/wifi-receiver-unisem](https://github.com/zorba1029/wifi-receiver-unisem) |
| 2 | collector-stations | Scala · Akka · Redis | Splits, enriches and de-duplicates the records, then produces them to Kafka | [zorba1029/wifi-collector-unisem](https://github.com/zorba1029/wifi-collector-unisem) |
| 3 | **analyzer** (this project) | Scala · Akka · Quartz | Computes visit and flow statistics and stores the results in the database | [zorba1029/wifi-analyzer-unisem](https://github.com/zorba1029/wifi-analyzer-unisem) |
| 4 | api-server | Scala · Akka HTTP | Receives sensor status reports and serves the sensor-to-station mapping | [zorba1029/wifi-api-server-unisem](https://github.com/zorba1029/wifi-api-server-unisem) |

Data flows through 1 → 2 → 3; 4 is a support server for sensor status reports and the mapping.

## Tech stack

Scala 2.12.6, sbt 1.1.5, Akka 2.5.11, kafka-clients 1.0.0, HikariCP 2.7.5, Quartz 2.2.1, circe 0.9.3, MySQL Connector/J and MariaDB Connector/J, Logback.

## What it does

### Visit and flow statistics

`global_dev_tbl` holds each device's state for the current day (last station, last detection time). For every incoming record:

| Device state for the day | Action |
|---|---|
| Not seen yet | Register the device; visit +1 for the station in that hour |
| Same station, more than 30 minutes since the last detection | Visit +1; update the last detection time |
| Same station, within 30 minutes | Nothing |
| Different station | Visit +1 for the new station; flow +1 (previous station → new station); update station and time |

Visits go to `station_stats_hourly` and flows to `flows_stats_hourly`. Both tables hold one row per day with columns `hour_00` to `hour_23`.

### Raw detection log

`LogProcessActor` buffers records and inserts them into `ISTB1.ISTB2` (sensor ID, device, RSSI, time) in one statement when 1,000 records have accumulated or every 5 seconds.

### Scheduled jobs

- **Hourly:** create today's and tomorrow's daily partitions (`pYYYY_MM_DD`) for the three tables, pre-insert zero rows for every station and station pair, and drop `global_dev_tbl` partitions that are 3–4 days old.
- **Monthly aggregation:** sum last month's hourly statistics into `station_stats_monthly` and `flows_stats_monthly`.

## Configuration

Main keys in `application.conf` (`analyzer-cloud.conf` is an alternative for the cloud environment):

| Block | Key | Meaning |
|---|---|---|
| `analyzer.consumer` | `analyzer_topic`, `analyzer_group` | Statistics topic and consumer group |
| `analyzer.consumer` | `device_log_topic`, `device_log_group` | Log topic and consumer group |
| `analyzer.consumer` | `analyzer_broker_info` | Kafka B address |
| `analyzer.consumer` | `consumer_count`, `device_logger_count` | Actor pool sizes (10 and 5) |
| `analyzer` | `timezone_delta` | Hours added to the server clock for partition and monthly jobs |
| `AnalyzerMysqlDB.db` | `url`, `user`, `password` | Statistics database (`metro_istanbul`) |
| `DeviceLogDB.db` | `url`, `user`, `password` | Log database (`ISTB1`) |

## Build and run

Create the Kafka topics first:

```bash
bin/kafka-topics.sh --create --zookeeper localhost:2181 --replication-factor 1 --partitions 5 --topic "topic-analyzer-trial"
```

```bash
bin/kafka-topics.sh --create --zookeeper localhost:2181 --replication-factor 1 --partitions 3 --topic "topic-device-log-trial"
```

The `STATION` table (in `metro_istanbul`) and the `ISTB2` table (in `ISTB1`) must already exist. The statistics tables are created automatically.

```bash
sbt assembly
```

```bash
java -Dconfig.file=application.conf -Xmx1g -Dlogback.configurationFile=./logback.xml -cp target/scala-2.12/metrobus-analyzer.jar com.unisem.metrobus.analyzer.MetrobusAnalyzerMain
```

A lock on `/tmp/lock_analyzer` prevents a second instance. Logs go to `logs/analyzer.log`.

## Known issues

- The monthly job currently runs on a 5-minute test trigger; the trigger for the 1st of each month at 03:05 is commented out in `CronJobScheduler.scala`.
- Partitions of `station_stats_hourly` and `flows_stats_hourly` are never dropped and grow by one per day.
- Records for the same device can be handled concurrently by different actors without a transaction or lock, which can double-count a visit.
- If one row of a bulk log insert fails (duplicate key, non-numeric sensor ID), the whole batch of up to 1,000 records is lost.
- Queries name the partition explicitly, so a record dated outside today/tomorrow fails with an SQL error and is dropped.
- The process exits when a partition cannot be created.
- `scripts/run-analyzer.sh` is missing `java -` and refers to a JAR name different from `assemblyJarName`.
- The configuration files contain database passwords in plain text.

## Further reading

[ARCHITECTURE.md](ARCHITECTURE.md) describes the whole system (sections 1–4) and this project in detail (section 5). A Korean version is in [ARCHITECTURE-ko.md](ARCHITECTURE-ko.md).
