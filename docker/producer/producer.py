#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Producer: 从 MySQL(twitch_chat) 拉取弹幕事件 -> 发送到 Kafka

Kafka message:
- key: room_id
- value(JSON): {
    "id": <int/str>,
    "event_time": "YYYY-MM-DD HH:MM:SS",
    "room_id": "...",
    "user_id": "...",
    "event_type": "...",
    "text": "..."
  }

说明：
- 你的 room_msg_cnt_10m 表在 twitch_dashboard 库中，由 Spark 聚合写入；本 Producer 只负责把原始事件送入 Kafka。
"""

import os
import json
import time
import argparse
from datetime import datetime
from typing import Any, Dict, Optional, Tuple

import pymysql
from kafka import KafkaProducer


def dt_to_str(x: Any) -> str:
    if isinstance(x, datetime):
        return x.strftime("%Y-%m-%d %H:%M:%S")
    return str(x)


def load_checkpoint(path: str) -> Optional[Tuple[str, int]]:
    if not path or not os.path.exists(path):
        return None
    with open(path, "r", encoding="utf-8") as f:
        obj = json.load(f)
    return obj.get("last_event_time"), int(obj.get("last_id", 0))


def save_checkpoint(path: str, last_event_time: str, last_id: int) -> None:
    if not path:
        return
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(
            {"last_event_time": last_event_time, "last_id": last_id},
            f,
            ensure_ascii=False,
        )
    os.replace(tmp, path)


def parse_dt(s: str) -> datetime:
    # 兼容 "YYYY-MM-DD HH:MM:SS" / "YYYY-MM-DDTHH:MM:SS"
    s = s.strip().replace("T", " ").replace("Z", "")
    return datetime.fromisoformat(s)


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
    p.add_argument("--mysql-table", default=os.getenv("MYSQL_TABLE", "chat_events"))

    # 事件表字段名（按你真实表结构覆盖）
    p.add_argument("--col-id", default=os.getenv("COL_ID", "id"))
    p.add_argument("--col-time", default=os.getenv("COL_TIME", "event_time"))
    p.add_argument("--col-room", default=os.getenv("COL_ROOM", "room_id"))
    p.add_argument("--col-user", default=os.getenv("COL_USER", "user_id"))
    p.add_argument("--col-type", default=os.getenv("COL_TYPE", "event_type"))
    p.add_argument("--col-text", default=os.getenv("COL_TEXT", "text"))

    # ===== Kafka =====
    p.add_argument(
        "--kafka-bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "kafka:19092")
    )
    p.add_argument(
        "--kafka-topic", default=os.getenv("KAFKA_TOPIC", "twitchchat_events")
    )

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
        last_time_str, last_id = "1970-01-01 00:00:00", 0
    else:
        last_time_str, last_id = ckpt

    sql = f"""
    SELECT
        `{args.col_id}`   AS _id,
        `{args.col_time}` AS _t,
        `{args.col_room}` AS room_id,
        `{args.col_user}` AS user_id,
        `{args.col_type}` AS event_type,
        `{args.col_text}` AS text
    FROM `{args.mysql-table if False else args.mysql_table}`  -- 防止某些编辑器误替换
    WHERE
        (`{args.col_time}` > %s)
        OR (`{args.col_time}` = %s AND `{args.col_id}` > %s)
    ORDER BY `{args.col_time}` ASC, `{args.col_id}` ASC
    LIMIT %s
    """

    print(
        f"[producer] mysql={args.mysql_user}@{args.mysql_host}:{args.mysql_port}/"
        f"{args.mysql_db}.{args.mysql_table} -> kafka={args.kafka_bootstrap} topic={args.kafka_topic} "
        f"start_from=({last_time_str}, {last_id}) replay={args.replay} speedup={args.speedup}"
    )

    prev_event_dt: Optional[datetime] = None
    sent_total = 0
    sent_since_flush = 0

    try:
        while True:
            with conn.cursor() as cur:
                cur.execute(
                    sql, (last_time_str, last_time_str, last_id, args.batch_size)
                )
                rows = cur.fetchall()

            if not rows:
                time.sleep(args.poll_interval)
                continue

            for r in rows:
                _id = r["_id"]
                _t = r["_t"]

                if isinstance(_t, datetime):
                    event_dt = _t
                else:
                    event_dt = parse_dt(str(_t))

                # 回放节奏（可选）
                if args.replay and prev_event_dt is not None:
                    delta = (event_dt - prev_event_dt).total_seconds()
                    if delta > 0:
                        sleep_s = min(
                            delta / max(args.speedup, 1e-9), max(args.max_sleep, 0.0)
                        )
                        if sleep_s > 0:
                            time.sleep(sleep_s)
                prev_event_dt = event_dt

                room_id = "" if r.get("room_id") is None else str(r.get("room_id"))

                payload: Dict[str, Any] = {
                    "id": _id,
                    "event_time": dt_to_str(event_dt),
                    "room_id": room_id,
                    "user_id": (
                        None if r.get("user_id") is None else str(r.get("user_id"))
                    ),
                    "event_type": (
                        None
                        if r.get("event_type") is None
                        else str(r.get("event_type"))
                    ),
                    "text": "" if r.get("text") is None else str(r.get("text")),
                }

                producer.send(args.kafka_topic, key=room_id, value=payload)

                # 更新断点（以 (event_time, id) 单调推进）
                last_time_str = payload["event_time"]
                try:
                    last_id = int(_id)
                except Exception:
                    # 如果 id 不是 int，就退化为字符串 hash（但仍建议你把 id 设计成 int/bigint）
                    last_id = last_id + 1

                sent_total += 1
                sent_since_flush += 1

                if sent_since_flush >= args.flush_every:
                    producer.flush(timeout=30)
                    save_checkpoint(args.checkpoint, last_time_str, last_id)
                    print(
                        f"[producer] sent={sent_total} ckpt=({last_time_str}, {last_id})"
                    )
                    sent_since_flush = 0

            # 每个 batch 结束也落一次断点，避免崩溃回退太多
            producer.flush(timeout=30)
            save_checkpoint(args.checkpoint, last_time_str, last_id)

    except KeyboardInterrupt:
        print("\n[producer] Ctrl+C, flushing & saving checkpoint...")
        try:
            producer.flush(timeout=30)
        except Exception:
            pass
        try:
            save_checkpoint(args.checkpoint, last_time_str, last_id)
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
