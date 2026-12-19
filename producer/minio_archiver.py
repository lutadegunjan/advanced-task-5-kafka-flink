import json
import os
import time
import uuid
from datetime import datetime, timezone

import pyarrow as pa
import pyarrow.parquet as pq
from kafka import KafkaConsumer
from minio import Minio

KAFKA = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = "coinbase-ticker"
BUCKET = os.getenv("MINIO_BUCKET", "task5-raw-archive")

minio = Minio(
    os.getenv("MINIO_ENDPOINT", "task5-minio:9000"),
    access_key=os.environ["MINIO_ROOT_USER"],
    secret_key=os.environ["MINIO_ROOT_PASSWORD"],
    secure=False,
)

if not minio.bucket_exists(BUCKET):
    minio.make_bucket(BUCKET)

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=KAFKA,
    group_id="task5-minio-archiver",
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    value_deserializer=lambda value: json.loads(value.decode("utf-8")),
    consumer_timeout_ms=5000,
)

print(f"Archiver started: topic={TOPIC}, bucket={BUCKET}", flush=True)

def archive(records):
    if not records:
        return

    now = datetime.now(timezone.utc)
    rows = []

    for message, raw in records:
        rows.append({
            "topic": message.topic,
            "partition": message.partition,
            "offset": message.offset,
            "kafka_key": message.key.decode("utf-8") if message.key else None,
            "event_timestamp": str(raw.get("event_timestamp", "")),
            "product_id": str(raw.get("product_id", "")),
            "sequence_num": str(raw.get("sequence_num", "")),
            "raw_json": json.dumps(raw, separators=(",", ":")),
            "archived_at": now.isoformat(),
        })

    table = pa.Table.from_pylist(rows)
    filename = os.path.join(os.getenv("TEMP", "."), f"{uuid.uuid4().hex}.parquet")
    pq.write_table(table, filename, compression="snappy")

    day = now.strftime("%Y-%m-%d")
    object_name = f"coinbase-ticker/date={day}/{os.path.basename(filename)}"

    minio.fput_object(BUCKET, object_name, filename)
    consumer.commit()

    os.remove(filename)
    print(f"Archived {len(rows)} records: {object_name}", flush=True)

try:
    batch = []
    last_flush = time.monotonic()

    while True:
        polled = consumer.poll(timeout_ms=3000, max_records=500)

        for messages in polled.values():
            for message in messages:
                batch.append((message, message.value))

        if batch and (
            len(batch) >= 100
            or time.monotonic() - last_flush >= 15
        ):
            archive(batch)
            batch = []
            last_flush = time.monotonic()

except KeyboardInterrupt:
    if batch:
        archive(batch)
finally:
    consumer.close()
