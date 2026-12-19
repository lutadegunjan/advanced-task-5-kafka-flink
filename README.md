# Advanced Task 5 - Kafka + Flink Streaming Pipeline

## Overview

This project implements a real-time cryptocurrency data pipeline using Apache Kafka and Apache Flink, with ClickHouse as the analytical sink and MinIO as the raw-data archive.

The objective is to replace the NiFi-based streaming workflow with a Kafka + Flink architecture while retaining historical replay, fault recovery, and data validation capabilities.

The pipeline consumes live Coinbase ticker events, processes them using event-time semantics, removes duplicate events, writes processed data to ClickHouse, and archives raw events in Parquet format in MinIO.

## Architecture

```text
Coinbase Advanced Trade WebSocket
               |
               v
       Python Kafka Producer
               |
               v
       Kafka: coinbase-ticker
               |
               v
         Apache Flink
         - Event-time processing
         - Watermarks
         - Stateful deduplication
         - Tumbling windows
         - Late-event handling
               |
               v
            ClickHouse
       task5.coinbase_ticker_v2


Kafka Topic
   |
   v
Python MinIO Archiver
   |
   v
MinIO: task5-raw-archive
   |
   v
Parquet Files
   |
   v
Historical Replay Script
   |
   v
ClickHouse
task5.coinbase_ticker_replay_validation
```

## Technology Stack

| Component | Technology |
|---|---|
| Streaming source | Coinbase Advanced Trade WebSocket |
| Producer | Python |
| Message broker | Apache Kafka 3.9.1 |
| Stream processing | Apache Flink 1.20.2 |
| Processing language | Java |
| Analytical database | ClickHouse |
| Object storage | MinIO |
| Archive format | Apache Parquet |
| Containerization | Docker Compose |

## Project Structure

```text
Advanced_Task_5_Kafka_Flink/
|
├── contracts/
│   └── coinbase_ticker.json
|
├── flink/
│   ├── pom.xml
│   ├── validate_clickhouse.sql
│   ├── validate_kafka.sql
│   └── src/main/java/com/springer/task5/
│       └── CoinbaseFlinkJob.java
|
├── producer/
│   ├── coinbase_producer.py
│   ├── minio_archiver.py
│   ├── replay_minio_to_clickhouse.py
│   └── requirements.txt
|
├── docker-compose.yml
├── docker-compose.archive.yml
└── .gitignore
```

## Processing Implementation

### 1. Kafka Producer

The Python producer connects to the Coinbase Advanced Trade WebSocket and publishes live ticker events to the Kafka topic:

`coinbase-ticker`

The producer uses Kafka acknowledgements (`acks=all`) to improve message durability.

### 2. Flink Stream Processing

The Java Flink application implements:

- Kafka-based event consumption.
- Event-time timestamp assignment.
- Five-second out-of-orderness watermarking.
- Stateful event deduplication using a one-day state TTL.
- Ten-second tumbling event-time windows.
- Thirty-second allowed lateness.
- Batched ClickHouse HTTP inserts.
- Checkpoint-based state recovery.

The deduplication key is:

`product_id + sequence_num + event_timestamp`

Including the event timestamp avoids incorrectly treating events with reused sequence numbers as identical.

### 3. ClickHouse Sink

Live processed events are written to:

`task5.coinbase_ticker_v2`

The table uses a `ReplacingMergeTree` engine with the sorting key:

`(product_id, sequence_num, event_timestamp)`

This supports event-level deduplication during ClickHouse background merges.

Validation queries use `uniqExact` to compare total rows against distinct event keys independently of background merges.

### 4. MinIO Archival

The Python archiver consumes the Kafka topic and stores raw messages as Parquet files.

- Bucket: `task5-raw-archive`
- Object prefix: `coinbase-ticker/`
- Partitioning: event date
- Archive format: Apache Parquet
- Consumer offsets are committed after successful object uploads.

This provides a historical raw-data archive for replay and recovery workflows.

### 5. Historical Replay

The replay script reads Parquet objects from MinIO, extracts the original event payloads, and inserts the records into ClickHouse.

Validation destination:

`task5.coinbase_ticker_replay_validation`

A separate validation table is used to keep replay results independent of the live streaming table.

## Configuration

Create a local `.env` file in the project root. Do not commit credentials.

Required environment variables:

```env
CLICKHOUSE_USER=your_clickhouse_user
CLICKHOUSE_PASSWORD=your_clickhouse_password

MINIO_ROOT_USER=your_minio_user
MINIO_ROOT_PASSWORD=your_minio_password
```

For scripts running directly on Windows, configure the local service endpoints:

```powershell
$env:KAFKA_BOOTSTRAP = "localhost:9094"

$env:MINIO_ENDPOINT = "localhost:9002"

$env:MINIO_BUCKET = "task5-raw-archive"

$env:CLICKHOUSE_URL = "http://localhost:8123/"
```

The Windows archiver and replay scripts use local host endpoints, whereas containers use Docker-network service names.

## Running the Infrastructure

Start the configured infrastructure:

```powershell
docker compose up -d
```

Check service status:

```powershell
docker compose ps
```

Build the Flink application:

```powershell
cd flink

mvn clean package

cd ..
```

The generated application JAR is:

`flink/target/task5-flink-pipeline-1.0.0.jar`

The Flink JobManager interface is available at:

`http://localhost:8081`

## Validation Results

The following results were observed during the December 19, 2026 validation session.

### 1. Live Streaming Validation

| Metric | Final observed result |
|---|---:|
| Flink job state | RUNNING |
| Running Flink tasks | 3 |
| Failed Flink tasks | 0 |
| TaskManagers | 1 |
| TaskManager slots | 2 |
| ClickHouse live rows | 43,803 |
| Distinct live event keys | 43,803 |
| Duplicate event keys | 0 |
| Latest observed event | 2026-12-19 15:24:50 UTC |

The ClickHouse live table reached 43,803 rows with 43,803 distinct event keys during the final post-recovery validation.

### 2. Checkpoint and Recovery Validation

The Flink application uses checkpointing to preserve processing state and support recovery.

A previously created savepoint was used to restore the running job during earlier validation.

During the TaskManager failure drill, the following checkpoint was observed:

| Metric | Observed result |
|---|---:|
| Latest completed checkpoint | 1004 |
| Checkpoint status | COMPLETED |
| Checkpoint type | CHECKPOINT |
| Acknowledged subtasks | 3/3 |
| Checkpoint state size | 2,242,774 bytes |
| Checkpoint duration | 107 ms |
| Checkpoint discarded | No |

Checkpoint #1004 completed successfully after TaskManager recovery, with all three subtasks acknowledged.

### 3. TaskManager Failure and Recovery Drill

A controlled TaskManager failure test was performed on December 19, 2026.

#### Test procedure

1. Captured the pre-failure ClickHouse baseline.
2. Stopped the Flink TaskManager while Kafka, the producer, JobManager, and ClickHouse remained running.
3. Observed the Flink job enter the `RESTARTING` state after TaskManager loss.
4. Restarted the TaskManager.
5. Verified that the TaskManager registered again with two available slots.
6. Verified that all three Flink tasks returned to the `RUNNING` state.
7. Checked completed checkpoints, Kafka consumer offsets, and ClickHouse event counts.

#### Recovery results

| Metric | Before failure | Final post-recovery |
|---|---:|---:|
| ClickHouse rows | 41,657 | 43,803 |
| Distinct event keys | 41,657 | 43,803 |
| Duplicate rows | 0 | 0 |
| Flink running tasks | 3 | 3 |
| Flink failed tasks | 0 | 0 |

Additional recovery evidence:

- Flink detected TaskManager loss and entered `RESTARTING`.
- The TaskManager successfully re-registered with two slots.
- All three Flink tasks returned to `RUNNING`.
- Checkpoint #1004 completed successfully with 3/3 acknowledgements.
- ClickHouse ingestion resumed and continued increasing.
- ClickHouse increased from 43,253 to 43,803 rows during the final observation period, adding 550 unique events.

#### Kafka consumer lag during recovery

| Metric | First check | Second check |
|---|---:|---:|
| Current committed offset | 173,299 | 173,522 |
| Log-end offset | 173,310 | 173,526 |
| Consumer lag | 11 | 4 |

The committed Kafka offset advanced by 223 messages while consumer lag decreased from 11 to 4.

The Kafka consumer group CLI reported no active members during these checks. Therefore, the offset progression and Flink REST status were used together as recovery evidence rather than treating the group-membership output as definitive proof of job health.

#### Recovery conclusion

The test demonstrated successful TaskManager failure detection, worker re-registration, Flink task recovery, checkpoint completion, and resumed ClickHouse ingestion.

No duplicate event keys were observed in the final ClickHouse validation.

This test does not independently establish zero event loss across the entire failure interval.

### 4. MinIO Archival Results

| Metric | Observed result |
|---|---:|
| Archive objects | 411 |
| Archive size | Approximately 9.05 MB |
| Storage format | Parquet |
| Archive bucket | task5-raw-archive |

The archiver was stopped with no active consumer members. Its committed Kafka offset was 23 messages behind the log end at the observed shutdown.

Therefore, complete archival coverage of every published Kafka message has not been established.

### 5. Historical Replay Results

| Metric | Observed result |
|---|---:|
| Archive objects processed | 411 |
| Records replayed | 144,387 |
| ClickHouse replay rows | 144,387 |
| Unique event keys | 144,387 |
| Duplicate event keys | 0 |

Observed replay event-time range:

`2026-12-02 10:39:09.793` to `2026-12-19 14:50:38.802` UTC.

The replay validation table contained 144,387 rows and 144,387 distinct event keys.

These results demonstrate successful replay of the archived objects. They do not establish that the archive contains every Kafka event.

## Useful Validation Queries

### Live ClickHouse Pipeline

```sql
SELECT
    count() AS total_rows,
    uniqExact(tuple(product_id, sequence_num, event_timestamp)) AS unique_events,
    count() - uniqExact(tuple(product_id, sequence_num, event_timestamp)) AS duplicate_rows,
    max(event_timestamp) AS latest_event,
    max(ingested_at) AS latest_ingestion
FROM task5.coinbase_ticker_v2;
```

### Historical Replay Validation

```sql
SELECT
    count() AS replay_rows,
    uniqExact(tuple(product_id, sequence_num, event_timestamp)) AS unique_events,
    count() - uniqExact(tuple(product_id, sequence_num, event_timestamp)) AS duplicate_rows,
    min(event_timestamp) AS first_event,
    max(event_timestamp) AS last_event
FROM task5.coinbase_ticker_replay_validation;
```

### Kafka Topic Offset

```powershell
docker exec task5-kafka /opt/kafka/bin/kafka-get-offsets.sh `
    --bootstrap-server localhost:9092 `
    --topic coinbase-ticker `
    --time -1
```

### Kafka Consumer Group Status

```powershell
docker exec task5-kafka /opt/kafka/bin/kafka-consumer-groups.sh `
    --bootstrap-server localhost:9092 `
    --describe `
    --group task5-flink-coinbase
```

### Flink Job Overview

```powershell
Invoke-RestMethod http://localhost:8081/jobs/overview
```

### Flink Checkpoint Status

```powershell
Invoke-RestMethod `
    "http://localhost:8081/jobs/2389de70440297d010c24708a5eeadf6/checkpoints"
```

## Delivery Guarantees and Limitations

### Delivery Guarantees

- Kafka producer acknowledgements are configured with `acks=all`.
- MinIO archival commits consumer offsets after successful object uploads.
- Flink checkpointing and savepoint restoration have been observed successfully.
- Stateful deduplication uses the event key `product_id + sequence_num + event_timestamp`.
- ClickHouse uses `ReplacingMergeTree` to support duplicate control during background merges.
- The replay validation confirms 144,387 unique event keys across the 411 processed archive objects.

### Known Limitations

- The custom ClickHouse HTTP sink is not transaction