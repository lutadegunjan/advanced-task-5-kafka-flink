# Advanced Task 5 - Kafka + Flink Streaming Pipeline



## Overview



This project implements a real-time cryptocurrency data pipeline using Apache Kafka and Apache Flink, with ClickHouse as the analytical sink and MinIO as the raw-data archive.



The objective is to replace the NiFi-based streaming workflow with a Kafka + Flink architecture while retaining historical replay and recovery capabilities.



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

         - Deduplication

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

â”‚

â”œâ”€â”€ contracts/

â”‚   â””â”€â”€ coinbase_ticker.json

â”‚

â”œâ”€â”€ flink/

â”‚   â”œâ”€â”€ pom.xml

â”‚   â”œâ”€â”€ validate_clickhouse.sql

â”‚   â”œâ”€â”€ validate_kafka.sql

â”‚   â””â”€â”€ src/main/java/com/springer/task5/

â”‚       â””â”€â”€ CoinbaseFlinkJob.java

â”‚

â”œâ”€â”€ producer/

â”‚   â”œâ”€â”€ coinbase_producer.py

â”‚   â”œâ”€â”€ minio_archiver.py

â”‚   â”œâ”€â”€ replay_minio_to_clickhouse.py

â”‚   â””â”€â”€ requirements.txt

â”‚

â”œâ”€â”€ docker-compose.yml

â”œâ”€â”€ docker-compose.archive.yml

â””â”€â”€ .gitignore

```



## Processing Implementation



### 1. Kafka Producer



The Python producer connects to the Coinbase Advanced Trade WebSocket and publishes ticker events to the Kafka topic:



`coinbase-ticker`



The Kafka producer uses acknowledgements (`acks=all`) to improve message durability.



### 2. Flink Stream Processing



The Java Flink application implements:



\- Kafka-based event consumption.

\- Event-time timestamp assignment.

\- Five-second out-of-orderness watermarking.

\- Stateful event deduplication using a one-day state TTL.

\- Ten-second tumbling event-time windows.

\- Thirty-second allowed lateness.

\- Batched ClickHouse HTTP inserts.



The deduplication key includes:



`product_id + sequence_num + event_timestamp`



Including the event timestamp avoids incorrectly treating reused Coinbase sequence numbers as identical events.



### 3. ClickHouse Sink



Live processed events are written to:



`task5.coinbase_ticker_v2`



The table uses a `ReplacingMergeTree` engine with the sorting key:



`(product_id, sequence_num, event_timestamp)`



This supports event-level deduplication during ClickHouse merges. Validation queries use `uniqExact` to measure distinct events independently of background merges.



### 4. MinIO Archival



The Python archiver consumes the Kafka topic and stores raw messages as Parquet files.



\- Bucket: `task5-raw-archive`

\- Object prefix: `coinbase-ticker/`

\- Partitioning: event date

\- Consumer commits occur after successful object uploads.



This provides a historical raw-data archive for replay.



### 5. Historical Replay



The replay script reads Parquet objects from MinIO, extracts the original event payloads, and inserts the records into ClickHouse.



Validation destination:



`task5.coinbase_ticker_replay_validation`



A separate validation table is used to avoid mixing replay results with older replay data.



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



The Flink application is submitted to the JobManager at:



`http://localhost:8081`



## Validation Results



The following results were observed during the December 19, 2026 validation session.



### Live Streaming



| Metric | Observed result |

|---|---:|

| Flink job state | RUNNING |

| Running Flink tasks | 3 |

| TaskManagers | 1 |

| ClickHouse live rows | 35,207 |

| Distinct live event keys | 35,207 |

| Latest observed event | 2026-12-19 14:56:04 UTC |



Kafka offset advanced from 164,580 to 165,112 during the live-progress verification. ClickHouse row count increased from 34,457 to 35,207.



### Checkpoint and Recovery



| Metric | Result |

|---|---:|

| Total checkpoints | 339 |

| Completed checkpoints | 338 |

| Failed checkpoints | 1 |

| Restored checkpoints | 1 |

| Latest checkpoint | 837 |

| Latest checkpoint state | COMPLETED |

| Latest checkpoint duration | 391 ms |

| Restored from savepoint | Yes |



The running job was restored from a previously created savepoint.



### MinIO Archival



| Metric | Result |

|---|---:|

| Archive objects | 411 |

| Archive size | 9.05 MB |

| Storage format | Parquet |

| Archive bucket | task5-raw-archive |



The archiver was stopped with no active consumer members. Its committed Kafka offset was 23 messages behind the log end at the observed shutdown. Therefore, complete archival of every published message has not been established.



### Historical Replay



| Metric | Result |

|---|---:|

| Archive objects processed | 411 |

| Records replayed | 144,387 |

| ClickHouse replay rows | 144,387 |

| Unique event keys | 144,387 |

| Duplicate event keys | 0 |



Observed replay event-time range:



`2026-12-02 10:39:09.793` to `2026-12-19 14:50:38.802` UTC.



The replay validation table contained 144,387 rows and 144,387 distinct event keys.



## Useful Validation Queries



### Live ClickHouse pipeline



```sql

SELECT

   count() AS total_rows,

   uniqExact(tuple(product_id, sequence_num, event_timestamp)) AS unique_events,

   max(event_timestamp) AS latest_event,

   max(ingested_at) AS latest_ingestion

FROM task5.coinbase_ticker_v2;

```



### Historical replay validation



```sql

SELECT

   count() AS replay_rows,

   uniqExact(tuple(product_id, sequence_num, event_timestamp)) AS unique_events,

   min(event_timestamp) AS first_event,

   max(event_timestamp) AS last_event

FROM task5.coinbase_ticker_replay_validation;

```



### Kafka topic offset



```powershell

docker exec task5-kafka /opt/kafka/bin/kafka-get-offsets.sh `

   --bootstrap-server localhost:9092 `

   --topic coinbase-ticker `

   --time -1

```



### Flink job overview



```powershell

Invoke-RestMethod http://localhost:8081/jobs/overview

```



## Delivery Guarantees and Limitations



\- Kafka producer acknowledgements are configured with `acks=all`.

\- MinIO archival commits offsets after successful uploads, allowing uncommitted messages to be reprocessed.

\- Flink checkpointing and savepoint restoration have been observed successfully.

\- The custom ClickHouse HTTP sink is not transactionally coordinated with Flink checkpoints. Therefore, end-to-end exactly-once delivery is not guaranteed; the sink should be treated as at-least-once.

\- ClickHouse `ReplacingMergeTree` does not guarantee immediate physical deduplication before merges.

\- Complete Kafka archival coverage was not established; a 23-message lag remained at the observed archiver shutdown.

\- Full NiFi and Flink side-by-side parity has not yet been demonstrated.

\- The failure/recovery evidence covers savepoint restoration and checkpoint recovery; a complete documented failure-and-replay drill remains to be finalized.



## Future Improvements



\- Establish and document full NiFi/Flink side-by-side parity.

\- Complete a controlled failure and recovery drill.

\- Improve transactional or idempotent ClickHouse sink delivery.

\- Add automated archive completeness and Kafka lag monitoring.

\- Add automated schema-contract enforcement and validation tests.

\- Record a complete project demonstration.



## Conclusion



The project demonstrates a working Kafka + Flink streaming pipeline with event-time processing, stateful deduplication, ClickHouse ingestion, MinIO Parquet archival, historical replay, and checkpoint-based recovery.



The observed validation results demonstrate successful live ingestion and replay of 144,387 archived records with no duplicate event keys in the replay validation table.
