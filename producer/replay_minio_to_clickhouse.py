import json
import os
from urllib.request import Request, urlopen
from urllib.parse import quote
from minio import Minio
import pyarrow.parquet as pq
import io

bucket = os.getenv("MINIO_BUCKET", "task5-raw-archive")
client = Minio(
    os.getenv("MINIO_ENDPOINT", "task5-minio:9000"),
    access_key=os.environ["MINIO_ROOT_USER"],
    secret_key=os.environ["MINIO_ROOT_PASSWORD"],
    secure=False,
)

ch_user = os.environ["CLICKHOUSE_USER"]
ch_password = os.environ["CLICKHOUSE_PASSWORD"]
ch_url = os.getenv("CLICKHOUSE_URL", "http://localhost:8123/")

def query(sql, body=None):
    req = Request(
        ch_url + "?query=" + quote(sql),
        data=body,
        method="POST",
        headers={"X-ClickHouse-User": ch_user,
                 "X-ClickHouse-Key": ch_password}
    )
    with urlopen(req, timeout=60) as response:
        return response.read().decode()

objects = list(client.list_objects(bucket, recursive=True))
total = 0
batch = []

for obj in objects:
    if not obj.object_name.endswith(".parquet"):
        continue

    response = client.get_object(bucket, obj.object_name)
    try:
        table = pq.read_table(io.BytesIO(response.read()))
    finally:
        response.close()
        response.release_conn()

    for row in table.to_pylist():
        raw = json.loads(row["raw_json"])
        batch.append({
            "product_id": str(raw["product_id"]),
            "event_timestamp": str(raw["event_timestamp"]),
            "sequence_num": str(raw["sequence_num"]),
            "price": float(raw["price"]),
            "volume_24_h": float(raw["volume_24_h"]),
        })

        if len(batch) >= 500:
            data = b"".join(
                (json.dumps(r) + "\n").encode() for r in batch
            )
            query(
                "INSERT INTO task5.coinbase_ticker_replay_validation "
                "FORMAT JSONEachRow",
                data
            )
            total += len(batch)
            print(f"Replayed {total} records", flush=True)
            batch.clear()

if batch:
    data = b"".join(
        (json.dumps(r) + "\n").encode() for r in batch
    )
    query(
        "INSERT INTO task5.coinbase_ticker_replay_validation FORMAT JSONEachRow",
        data
    )
    total += len(batch)

print(f"REPLAY COMPLETE: {total} records from {len(objects)} archive objects")
print("Destination: task5.coinbase_ticker_replay_validation")

