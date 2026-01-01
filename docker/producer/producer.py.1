import os, json, time, random
from datetime import datetime, timezone
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

BOOTSTRAP = os.getenv("BOOTSTRAP_SERVERS", "kafka:19092")
TOPIC = os.getenv("TOPIC", "twitch_chat_raw")
PID = int(os.getenv("PRODUCER_ID", "1"))


def make_producer():
    return KafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        linger_ms=10,
        request_timeout_ms=10000,
        api_version_auto_timeout_ms=10000,
        retries=5,
    )


producer = None
for attempt in range(1, 61):  # 最多等 60 次（约 60 秒）
    try:
        producer = make_producer()
        # 触发一次 metadata 请求，尽早发现 advertised listeners 问题
        producer.partitions_for(TOPIC)
        print(f"[producer {PID}] connected to {BOOTSTRAP}")
        break
    except NoBrokersAvailable:
        print(f"[producer {PID}] waiting for kafka... ({attempt}/60) {BOOTSTRAP}")
        time.sleep(1)

if producer is None:
    raise RuntimeError(f"Kafka not available after retries: {BOOTSTRAP}")

rooms = ["1001", "1002", "1003"]
i = 0
while True:
    room_id = random.choice(rooms)
    msg = {
        "event_time": datetime.now(timezone.utc).isoformat(),
        "room_id": room_id,
        "producer_id": PID,
        "text": f"hello from producer {PID} #{i}",
    }
    producer.send(TOPIC, key=room_id, value=msg)
    producer.flush()
    i += 1
    time.sleep(0.2)
