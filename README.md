# Advanced Task 5 — Kafka + Flink Streaming Pipeline

## 1. Overview

This project implements a real-time cryptocurrency data pipeline using Apache Kafka and Apache Flink, with ClickHouse as the analytical sink and MinIO as the raw-data archive.

The objective is to replace the NiFi-based streaming workflow with a Kafka + Flink architecture while retaining historical replay, fault recovery, and data validation capabilities.

The pipeline consumes live Coinbase ticker events, processes them using event-time semantics, performs stateful deduplication, writes processed records to ClickHouse, and archives raw events in Parquet format in MinIO.

A limited NiFi Kafka-ingestion flow was also configured and verified to provide a practical comparison with the replacement architecture.

## 2. Architecture

### Main streaming pipeline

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
```

### Raw-data archival and replay

```text
Kafka: coinbase-ticker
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

### NiFi parity validation

```text
Kafka: coinbase-ticker
          |
          v
      NiFi ConsumeKafka
          |
          v
         PutFile
          |
          v
/tmp/nifi-parity/coinbase-ticker
```

The NiFi flow demonstrates Kafka consumption and JSON file output. It is a limited ingestion comparison, not a complete implementation of the original validation and quarantine workflow.

## 3. Technology Stack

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
| NiFi comparison | Apache NiFi 2.13.0 |
| Containerization | Docker Compose |

## 4. Project Structure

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

## 5. Processing Implementation

### 5.1 Kafka Producer

The Python producer connects to the Coinbase Advanced Trade WebSocket and publishes live ticker events to:

`coinbase-ticker`

Kafka producer acknowledgements are configured with `acks=all` to improve message durability.

### 5.2 Flink Stream Processing

The Java Flink application implements:

- Kafka-based event consumption.
- Event-time timestamp assignment.
- Five-second out-of-orderness watermarking.
- Stateful event deduplication.
- One-day deduplication state TTL.
- Ten-second tumbling event-time windows.
- Thirty-second allowed lateness.
- Batched ClickHouse HTTP inserts.
- Checkpoint-based state recovery.

The deduplication key is:

`product_id + sequence_num + event_timestamp`

Including the event timestamp helps distinguish events where sequence numbers may be reused.

### 5.3 ClickHouse Sink

Live processed records are written to:

`task5.coinbase_ticker_v2`

The table uses a `ReplacingMergeTree` engine with the sorting key:

`(product_id, sequence_num, event_timestamp)`

Validation queries use `uniqExact` to compare total rows against distinct event keys independently of background merges.

The custom HTTP sink is not transactional with Flink checkpoints. Therefore, the pipeline should not be described as end-to-end exactly-once.

### 5.4 MinIO Archival

The Python archiver consumes Kafka messages and stores raw events as Parquet objects.

| Setting | Value |
|---|---|
| Bucket | `task5-raw-archive` |
| Object prefix | `coinbase-ticker/` |
| Format | Apache Parquet |
| Partitioning | Event date |

The archiver commits Kafka consumer offsets after successful object uploads.

### 5.5 Historical Replay

The replay script reads Parquet objects from MinIO, extracts the original event payloads, and inserts the records into ClickHouse.

Replay destination:

`task5.coinbase_ticker_replay_validation`

A separate validation table keeps historical replay results independent of the live streaming table.

### 5.6 NiFi Kafka Ingestion Comparison

A limited NiFi flow was configured using:

`ConsumeKafka → PutFile`

Configuration and verification:

- Kafka broker: `task5-kafka:9092`
- Topic: `coinbase-ticker`
- Consumer group: `task5-nifi-parity-coinbase`
- Security protocol: `PLAINTEXT`
- Output directory: `/tmp/nifi-parity/coinbase-ticker`

Observed validation results:

| Metric | Result |
|---|---:|
| Output files observed | 196 |
| Output directory size | Approximately 164 KB |
| Sample output format | JSON |
| Sample product | BTC-USD |
| Required fields present | 5/5 |

The sample output contained:

- `product_id`
- `event_timestamp`
- `sequence_num`
- `price`
- `volume_24_h`

This verifies that NiFi successfully consumed Kafka events and wrote JSON records to disk.

**Scope limitation:** The NiFi comparison does not implement or demonstrate the complete Task 4 validation, invalid-record quarantine, failure handling, or ClickHouse delivery workflow. It should therefore be treated as limited Kafka-ingestion parity rather than full functional equivalence.

## 6. Configuration

Create a local `.env` file in the project root. Do not commit credentials.

```env
CLICKHOUSE_USER=your_clickhouse_user
CLICKHOUSE_PASSWORD=your_clickhouse_password

MINIO_ROOT_USER=your_minio_user
MINIO_ROOT_PASSWORD=your_minio_password
```

For scripts running directly on Windows, configure local service endpoints:

```powershell
$env:KAFKA_BOOTSTRAP = "localhost:9094"
$env:MINIO_ENDPOINT = "localhost:9002"
$env:MINIO_BUCKET = "task5-raw-archive"
$env:CLICKHOUSE_URL = "http://localhost:8123/"
```

Windows scripts use host endpoints, whereas containers use Docker-network service names.

## 7. Running the Infrastructure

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

Generated JAR:

`flink/target/task5-flink-pipeline-1.0.0.jar`

Flink JobManager interface:

`http://localhost:8081`

## 8. Validation Results

The following results were observed during the December 19, 2026 validation session.

### 8.1 Live Streaming Validation

| Metric | Observed result |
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

The live ClickHouse table reached 43,803 rows with 43,803 distinct event keys during the final post-recovery validation.

### 8.2 Checkpoint and Recovery Validation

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

### 8.3 TaskManager Failure and Recovery Drill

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

The Kafka consumer group CLI reported no active members during these checks. Therefore, offset progression and Flink REST status were used together as recovery evidence rather than treating group-membership output as definitive proof of job health.

#### Recovery conclusion

The test demonstrated successful TaskManager failure detection, worker re-registration, Flink task recovery, checkpoint completion, and resumed ClickHouse ingestion.

No duplicate event keys were observed in the