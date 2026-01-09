#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Producer: 从 MySQL 读取弹幕事件 -> 按时间顺序回放到 Kafka
"""

import argparse
import json
import os
import time
from datetime import datetime, timezone
from typing import Any, Dict, List

import pymysql
from kafka import KafkaProducer


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser()

    # ===== MySQL =====
    p.add_argument("--mysql-host", default=os.getenv("MYSQL_HOST", "host.docker.internal"))
    p.add_argument("--mysql-port", type=int, default=int(os.getenv("MYSQL_PORT", "3306")))
    p.add_argument("--mysql-user", default=os.getenv("MYSQL_USER", "root"))
    p.add_argument("--mysql-password", default=os.getenv("MYSQL_PASSWORD", ""))
    p.add_argument("--mysql-db", default=os.getenv("MYSQL_DB", "twitch_chat"))
    p.add_argument("--mysql-table", default=os.getenv("MYSQL_TABLE", "chat_message_static"))
    p.add_argument("--meta-table", default=os.getenv("META_TABLE", "segment_meta_static"))

    # 事件表字段名（按你真实表结构覆盖）
    p.add_argument("--col-stream", default=os.getenv("COL_STREAM", "stream_hash"))
    p.add_argument("--col-segment", default=os.getenv("COL_SEGMENT", "segment_no"))
    p.add_argument("--col-offset", default=os.getenv("COL_OFFSET", "offset_ms"))
    p.add_argument("--col-seq", default=os.getenv("COL_SEQ", "msg_seq"))
    p.add_argument("--col-user", default=os.getenv("COL_USER", "user_hash"))
    p.add_argument("--col-text", default=os.getenv("COL_TEXT", "message"))

    # ===== Kafka =====
    p.add_argument("--kafka-bootstrap", default=os.getenv("BOOTSTRAP_SERVERS", "kafka:19092"))
    p.add_argument("--kafka-topic", default=os.getenv("TOPIC", "twitchchat_events"))

    # ===== 回放 =====
    p.add_argument("--speedup", type=float, default=float(os.getenv("SPEEDUP", "120")))
    p.add_argument("--max-sleep", type=float, default=float(os.getenv("MAX_SLEEP", "0.1")))

    # ===== 运行参数 =====
    p.add_argument("--batch-size", type=int, default=int(os.getenv("BATCH_SIZE", "2000")))
    p.add_argument(
        "--flush-every", type=int, default=int(os.getenv("FLUSH_EVERY", "1000"))
    )
    p.add_argument("--producer-id", type=int, default=int(os.getenv("PRODUCER_ID", "1")))
    p.add_argument("--num-producers", type=int, default=int(os.getenv("NUM_PRODUCERS", "3")))
    p.add_argument("--rooms-per-producer", type=int, default=int(os.getenv("ROOMS_PER_PRODUCER", "24")))
    p.add_argument("--room-seed", type=int, default=int(os.getenv("ROOM_SEED", "42")))

    return p.parse_args()


def main() -> None:
    args = parse_args()
    speedup = max(args.speedup, 1e-9)
    # Ensure logs reach docker logs even when stdout is buffered.
    print_flush = lambda msg: print(msg, flush=True)

    producer = KafkaProducer(
        bootstrap_servers=[s.strip() for s in args.kafka_bootstrap.split(",") if s.strip()],
        acks="all",
        linger_ms=20,
        retries=10,
        max_in_flight_requests_per_connection=5,
        key_serializer=lambda k: (k or "").encode("utf-8"),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
    )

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

    total_rooms = max(args.num_producers, 1) * max(args.rooms_per_producer, 1)
    meta_sql = f"""
    SELECT stream_hash, stream_start_ts
    FROM (
        SELECT
            `{args.col_stream}` AS stream_hash,
            MIN(UNIX_TIMESTAMP(stream_start_date_utc)) AS stream_start_ts
        FROM `{args.meta_table}`
        GROUP BY `{args.col_stream}`
        ORDER BY RAND(%s)
        LIMIT %s
    ) picked
    ORDER BY stream_start_ts ASC
    """

    with conn.cursor() as cur:
        cur.execute(meta_sql, (args.room_seed, total_rooms))
        all_streams = cur.fetchall()

    all_streams = [
        r for r in all_streams if r.get("stream_hash") and r.get("stream_start_ts")
    ]
    if not all_streams:
        print_flush("[producer] no streams found in meta table, exiting.")
        return

    producer_index = max(args.producer_id - 1, 0)
    start_idx = producer_index * max(args.rooms_per_producer, 1)
    end_idx = start_idx + max(args.rooms_per_producer, 1)
    assigned_streams = all_streams[start_idx:end_idx]
    if not assigned_streams:
        print_flush(
            f"[producer] no streams assigned for producer {args.producer_id}, exiting."
        )
        return

    assigned_stream_hashes = [str(r["stream_hash"]) for r in assigned_streams]

    min_start_ts = min(r["stream_start_ts"] for r in all_streams)
    max_start_ts = max(r["stream_start_ts"] for r in all_streams)
    span = max(max_start_ts - min_start_ts, 0)

    sim_zero = time.time()
    epoch_base_ms = int(datetime(2026, 1, 1, tzinfo=timezone.utc).timestamp() * 1000)
    next_progress_log = sim_zero + 60.0 / speedup
    stream_sim_start: Dict[str, float] = {}
    sim_span_s = 3600.0
    real_span_s = sim_span_s / speedup
    for r in all_streams:
        stream_hash = str(r["stream_hash"])
        start_ts = int(r["stream_start_ts"])
        ratio = 0.0 if span == 0 else (start_ts - min_start_ts) / span
        stream_sim_start[stream_hash] = sim_zero + ratio * real_span_s

    print_flush(
        "[producer] mysql="
        f"{args.mysql_user}@{args.mysql_host}:{args.mysql_port}/{args.mysql_db}.{args.mysql_table} "
        f"kafka={args.kafka_bootstrap} topic={args.kafka_topic} "
        f"producer_id={args.producer_id}/{args.num_producers} rooms_per_producer={args.rooms_per_producer} "
        f"room_seed={args.room_seed} speedup={args.speedup}"
    )
    print_flush(
        f"[producer] picked_streams={len(all_streams)} ids="
        f"{[str(r['stream_hash']) for r in all_streams]}"
    )
    print_flush(
        f"[producer] assigned_streams={len(assigned_streams)} ids={assigned_stream_hashes}"
    )
    for stream_hash in assigned_stream_hashes:
        mapped_s = (stream_sim_start.get(stream_hash, sim_zero) - sim_zero) * speedup
        print_flush(
            f"[producer] room_start_sim_s room={stream_hash} start_s={mapped_s:.3f}"
        )

    placeholders = ",".join(["%s"] * len(assigned_stream_hashes))
    sql = f"""
    SELECT
        c.`{args.col_stream}`  AS stream_hash,
        c.`{args.col_segment}` AS segment_no,
        c.`{args.col_offset}`  AS offset_ms,
        c.`{args.col_seq}`     AS msg_seq,
        c.`{args.col_user}`    AS user_id,
        c.`{args.col_text}`    AS text,
        m.stream_start_ts      AS stream_start_ts,
        (m.stream_start_ts + (c.`{args.col_offset}` / 1000.0)) AS event_ts
    FROM `{args.mysql_table}` c
    JOIN (
        SELECT
            `{args.col_stream}` AS stream_hash,
            MIN(UNIX_TIMESTAMP(stream_start_date_utc)) AS stream_start_ts
        FROM `{args.meta_table}`
        GROUP BY `{args.col_stream}`
    ) m ON m.stream_hash = c.`{args.col_stream}`
    WHERE c.`{args.col_stream}` IN ({placeholders})
    ORDER BY
        event_ts ASC,
        c.`{args.col_stream}` ASC,
        c.`{args.col_segment}` ASC,
        c.`{args.col_offset}` ASC,
        c.`{args.col_seq}` ASC
    """

    sent_total = 0
    sent_since_flush = 0

    try:
        with conn.cursor() as cur:
            cur.execute(sql, (*assigned_stream_hashes,))
            while True:
                rows = cur.fetchmany(args.batch_size)
                if not rows:
                    break

                for r in rows:
                    stream_hash = str(r.get("stream_hash") or "")
                    offset_ms = int(r.get("offset_ms") or 0)
                    segment_no = int(r.get("segment_no") or 0)
                    sim_start = stream_sim_start.get(stream_hash, sim_zero)
                    # 计算加速时间
                    sim_start = stream_sim_start.get(stream_hash, sim_zero)
                    target_time = sim_start + (offset_ms / 1000.0 / speedup)
                    while True:
                        now = time.time()
                        if now >= next_progress_log:
                            elapsed_s = (now - sim_zero) * speedup
                            print_flush(f"[producer] sim_elapsed_s={elapsed_s:.0f}")
                            # 每600s模拟时间生成一下日志
                            next_progress_log += 600.0 / speedup
                        if now >= target_time:
                            break
                        sleep_s = target_time - now
                        if args.max_sleep > 0:
                            sleep_s = min(sleep_s, args.max_sleep)
                        if sleep_s > 0:
                            time.sleep(sleep_s)

                    mapped_start_ms = int((sim_start - sim_zero) * speedup * 1000.0)
                    payload: Dict[str, Any] = {
                        "event_time": epoch_base_ms + mapped_start_ms + offset_ms,
                        "room_id": stream_hash,
                        "user_id": None if r.get("user_id") is None else str(r.get("user_id")),
                        "text": "" if r.get("text") is None else str(r.get("text")),
                        "segment_no": segment_no,
                    }

                    producer.send(args.kafka_topic, key=stream_hash, value=payload)
                    sent_total += 1
                    sent_since_flush += 1

                    if sent_since_flush >= args.flush_every:
                        producer.flush(timeout=30)
                        print_flush(f"[producer] sent={sent_total}")
                        sent_since_flush = 0

        producer.flush(timeout=30)
        print_flush(f"[producer] all messages sent, total_sent={sent_total}, exiting.")

    except KeyboardInterrupt:
        print_flush("\n[producer] Ctrl+C, flushing...")
        try:
            producer.flush(timeout=30)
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
