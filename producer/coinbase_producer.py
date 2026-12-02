import json
import os
import time
from datetime import datetime, timezone

import websocket
from kafka import KafkaProducer

KAFKA = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = "coinbase-ticker"
URL = "wss://advanced-trade-ws.coinbase.com"

producer = KafkaProducer(
    bootstrap_servers=KAFKA,
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    retries=10,
    acks="all",
)

published = 0
rejected = 0

def on_message(ws, raw):
    global published, rejected

    try:
        message = json.loads(raw)

        if message.get("channel") != "ticker":
            return

        timestamp = message.get("timestamp")
        sequence = message.get("sequence_num")

        for event in message.get("events", []):
            for ticker in event.get("tickers", []):
                product = ticker.get("product_id")
                price = ticker.get("price")
                volume = ticker.get("volume_24_h")

                if product != "BTC-USD" or sequence is None:
                    rejected += 1
                    continue

                if timestamp is None or price is None or volume is None:
                    rejected += 1
                    continue

                try:
                    price = float(price)
                    volume = float(volume)
                    datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
                except (ValueError, TypeError):
                    rejected += 1
                    continue

                if price < 0 or volume < 0:
                    rejected += 1
                    continue

                record = {
                    "product_id": product,
                    "event_timestamp": timestamp,
                    "sequence_num": str(sequence),
                    "price": price,
                    "volume_24_h": volume,
                }

                producer.send(
                    TOPIC,
                    key=f"{product}:{sequence}".encode("utf-8"),
                    value=record,
                )
                published += 1

                if published % 10 == 0:
                    producer.flush()
                    print(
                        f"Published={published}, Rejected={rejected}, "
                        f"Latest BTC-USD price={price}",
                        flush=True,
                    )

    except Exception as exc:
        print(f"Message processing error: {exc}", flush=True)

def on_open(ws):
    print("Connected to Coinbase Advanced Trade WebSocket", flush=True)
    ws.send(json.dumps({
        "type": "subscribe",
        "product_ids": ["BTC-USD"],
        "channel": "ticker",
    }))

def on_error(ws, error):
    print(f"WebSocket error: {error}", flush=True)

def on_close(ws, code, reason):
    print(f"WebSocket closed: {code} {reason}", flush=True)

while True:
    try:
        ws = websocket.WebSocketApp(
            URL,
            on_open=on_open,
            on_message=on_message,
            on_error=on_error,
            on_close=on_close,
        )
        ws.run_forever(ping_interval=20, ping_timeout=10)
    except Exception as exc:
        print(f"Connection failure: {exc}", flush=True)

    print("Reconnecting in 5 seconds...", flush=True)
    time.sleep(5)
