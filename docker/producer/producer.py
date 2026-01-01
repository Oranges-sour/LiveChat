#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Producer: 从 MySQL(twitch_chat) 拉取弹幕事件 -> 发送到 Kafka

Kafka message:
- key: room_id
- value(JSON): {
    "event_time": <int>,  # offset_ms
    "room_id": "...",
    "user_id": "...",
    "text": "...",
    "segment_no": <int>
  }

说明：
- 你的 room_msg_cnt_10m 表在 twitch_dashboard 库中，由 Spark 聚合写入；本 Producer 只负责把原始事件送入 Kafka。
"""

import os
import json
import time
import argparse
from typing import Any, Dict, Optional, Tuple

import pymysql
from kafka import KafkaProducer


def load_checkpoint(path: str) -> Optional[Tuple[str, int, int, int]]:
    if not path or not os.path.exists(path):
        return None
    with open(path, "r", encoding="utf-8") as f:
        obj = json.load(f)
    return (
        obj.get("last_stream_hash") or "",
        int(obj.get("last_segment_no", 0)),
        int(obj.get("last_offset_ms", 0)),
        int(obj.get("last_msg_seq", 0)),
    )


def save_checkpoint(
    path: str,
    last_stream_hash: str,
    last_segment_no: int,
    last_offset_ms: int,
    last_msg_seq: int,
) -> None:
    if not path:
        return
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(
            {
                "last_stream_hash": last_stream_hash,
                "last_segment_no": last_segment_no,
                "last_offset_ms": last_offset_ms,
                "last_msg_seq": last_msg_seq,
            },
            f,
            ensure_ascii=False,
        )
    os.replace(tmp, path)


def main():
    p = argparse.ArgumentParser()

    # ===== MySQL: twitch_chat（原始弹幕事件来源）=====
    p.add_argument(
        "--mysql-host", default=os.getenv("MYSQL_HOST", "host.docker.internal")
    )
    p.add_argument(
        "--mysql-port", type=int, default=int(os.getenv("MYSQL_PORT", "3306"))
    )
    p.add_argument("--mysql-user", default=os.getenv("MYSQL_USER", "root"))
    p.add_argument("--mysql-password", default=os.getenv("MYSQL_PASSWORD", ""))
    p.add_argument("--mysql-db", default=os.getenv("MYSQL_DB", "twitch_chat"))
    p.add_argument(
        "--mysql-table", default=os.getenv("MYSQL_TABLE", "chat_message_static")
    )

    # 事件表字段名（按你真实表结构覆盖）
    p.add_argument("--col-stream", default=os.getenv("COL_STREAM", "stream_hash"))
    p.add_argument("--col-segment", default=os.getenv("COL_SEGMENT", "segment_no"))
    p.add_argument("--col-offset", default=os.getenv("COL_OFFSET", "offset_ms"))
    p.add_argument("--col-seq", default=os.getenv("COL_SEQ", "msg_seq"))
    p.add_argument("--col-user", default=os.getenv("COL_USER", "user_hash"))
    p.add_argument("--col-text", default=os.getenv("COL_TEXT", "message"))

    # ===== Kafka =====
    p.add_argument(
        "--kafka-bootstrap", default=os.getenv("BOOTSTRAP_SERVERS", "kafka:19092")
    )
    p.add_argument("--kafka-topic", default=os.getenv("TOPIC", "twitchchat_events"))

    # ===== 拉取与断点 =====
    p.add_argument(
        "--batch-size", type=int, default=int(os.getenv("BATCH_SIZE", "2000"))
    )
    p.add_argument(
        "--poll-interval", type=float, default=float(os.getenv("POLL_INTERVAL", "1.0"))
    )
    p.add_argument(
        "--checkpoint",
        default=os.getenv("CHECKPOINT", "/tmp/twitchchat_producer_checkpoint.json"),
    )

    # ===== 回放（可选）：按事件时间差 sleep，speedup>1 表示加速 =====
    p.add_argument(
        "--replay", action="store_true", default=os.getenv("REPLAY", "0") == "1"
    )
    p.add_argument("--speedup", type=float, default=float(os.getenv("SPEEDUP", "60")))
    p.add_argument(
        "--max-sleep", type=float, default=float(os.getenv("MAX_SLEEP", "0.2"))
    )

    # ===== 运行参数 =====
    p.add_argument(
        "--flush-every", type=int, default=int(os.getenv("FLUSH_EVERY", "2000"))
    )
    p.add_argument(
        "--producer-id", type=int, default=int(os.getenv("PRODUCER_ID", "1"))
    )
    p.add_argument(
        "--num-producers", type=int, default=int(os.getenv("NUM_PRODUCERS", "3"))
    )
    args = p.parse_args()

    # Kafka Producer
    producer = KafkaProducer(
        bootstrap_servers=[
            s.strip() for s in args.kafka_bootstrap.split(",") if s.strip()
        ],
        acks="all",
        linger_ms=20,
        retries=10,
        max_in_flight_requests_per_connection=5,
        key_serializer=lambda k: (k or "").encode("utf-8"),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
    )

    # MySQL 连接
    conn = pymysql.connect(
        host=args.mysql_host,
        port=args.mysql_port,
        user=args.mysql_user,
        password=args.mysql_password,
        database=args.mysql_db,
        charset="utf8mb4",
        cursorclass=pymysql.cursors.DictCursor,
        autocommit=True,
    )

    ckpt = load_checkpoint(args.checkpoint)
    if ckpt is None:
        last_stream_hash, last_segment_no, last_offset_ms, last_msg_seq = "", 0, 0, 0
    else:
        last_stream_hash, last_segment_no, last_offset_ms, last_msg_seq = ckpt

    sql = f"""
    SELECT
        `{args.col_stream}`  AS stream_hash,
        `{args.col_segment}` AS segment_no,
        `{args.col_offset}`  AS offset_ms,
        `{args.col_seq}`     AS msg_seq,
        `{args.col_user}`    AS user_id,
        `{args.col_text}`    AS text
    FROM `{args.mysql-table if False else args.mysql_table}`  -- 防止某些编辑器误替换
    WHERE
        (`{args.col_stream}`, `{args.col_segment}`, `{args.col_offset}`, `{args.col_seq}`)
          > (%s, %s, %s, %s)
        AND (
          MOD(
            CRC32(CONCAT(`{args.col_stream}`, '#', `{args.col_segment}`, '#', `{args.col_seq}`)),
            %s
          ) = %s
        )
    ORDER BY `{args.col_stream}` ASC, `{args.col_segment}` ASC, `{args.col_offset}` ASC, `{args.col_seq}` ASC
    LIMIT %s
    """

    print(
        f"[producer] mysql={args.mysql_user}@{args.mysql_host}:{args.mysql_port}/"
        f"{args.mysql_db}.{args.mysql_table} -> kafka={args.kafka_bootstrap} topic={args.kafka_topic} "
        f"start_from=({last_stream_hash},{last_segment_no},{last_offset_ms},{last_msg_seq}) "
        f"replay={args.replay} speedup={args.speedup} "
        f"producer_id={args.producer_id}/{args.num_producers}"
    )

    prev_offset_ms: Optional[int] = None
    sent_total = 0
    sent_since_flush = 0

    try:
        while True:
            with conn.cursor() as cur:
                cur.execute(
                    sql,
                    (
                        last_stream_hash,
                        last_segment_no,
                        last_offset_ms,
                        last_msg_seq,
                        max(args.num_producers, 1),
                        max(args.producer_id - 1, 0),
                        args.batch_size,
                    ),
                )
                rows = cur.fetchall()

            if not rows:
                time.sleep(args.poll_interval)
                continue

            for r in rows:
                stream_hash = "" if r.get("stream_hash") is None else str(
                    r.get("stream_hash")
                )
                segment_no = int(r.get("segment_no") or 0)
                offset_ms = int(r.get("offset_ms") or 0)
                msg_seq = int(r.get("msg_seq") or 0)

                # 回放节奏（可选）：按 offset_ms
                if args.replay and prev_offset_ms is not None:
                    delta_s = (offset_ms - prev_offset_ms) / 1000.0
                    if delta_s > 0:
                        sleep_s = min(
                            delta_s / max(args.speedup, 1e-9), max(args.max_sleep, 0.0)
                        )
                        if sleep_s > 0:
                            time.sleep(sleep_s)
                prev_offset_ms = offset_ms

                room_id = stream_hash

                payload: Dict[str, Any] = {
                    "event_time": offset_ms,
                    "room_id": room_id,
                    "user_id": None if r.get("user_id") is None else str(r.get("user_id")),
                    "text": "" if r.get("text") is None else str(r.get("text")),
                    "segment_no": segment_no,
                }

                producer.send(args.kafka_topic, key=room_id, value=payload)

                # 更新断点（以 (stream_hash, segment_no, offset_ms, msg_seq) 单调推进）
                last_stream_hash = stream_hash
                last_segment_no = segment_no
                last_offset_ms = offset_ms
                last_msg_seq = msg_seq

                sent_total += 1
                sent_since_flush += 1

                if sent_since_flush >= args.flush_every:
                    producer.flush(timeout=30)
                    save_checkpoint(
                        args.checkpoint,
                        last_stream_hash,
                        last_segment_no,
                        last_offset_ms,
                        last_msg_seq,
                    )
                    print(
                        f"[producer] sent={sent_total} ckpt=({last_stream_hash},{last_segment_no},{last_offset_ms},{last_msg_seq})"
                    )
                    sent_since_flush = 0

            # 每个 batch 结束也落一次断点，避免崩溃回退太多
            producer.flush(timeout=30)
            save_checkpoint(
                args.checkpoint,
                last_stream_hash,
                last_segment_no,
                last_offset_ms,
                last_msg_seq,
            )

    except KeyboardInterrupt:
        print("\n[producer] Ctrl+C, flushing & saving checkpoint...")
        try:
            producer.flush(timeout=30)
        except Exception:
            pass
        try:
            save_checkpoint(
                args.checkpoint,
                last_stream_hash,
                last_segment_no,
                last_offset_ms,
                last_msg_seq,
            )
        except Exception:
            pass
    finally:
        try:
            conn.close()
        except Exception:
            pass
        try:
            producer.close()
        except Exception:
            pass


if __name__ == "__main__":
    main()
