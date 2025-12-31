import os
import re
import csv
import json
import argparse
from datetime import datetime, timezone
import mysql.connector

CHAT_FILE_RE = re.compile(r"^([0-9a-fA-F]{16,128})_([0-9])\.csv$")
META_FILE_RE = re.compile(r"^([0-9a-fA-F]{16,128})_([0-9])_meta\.json$")


def iso_z_to_mysql_datetime(iso_str: str):
    """
    Convert '2019-09-21T21:33:36Z' -> '2019-09-21 21:33:36' (UTC, naive).
    Return None if parse fails.
    """
    if not iso_str:
        return None
    try:
        s = iso_str.strip()
        # handle Zulu
        if s.endswith("Z"):
            dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
        else:
            dt = datetime.fromisoformat(s)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
        dt_utc = dt.astimezone(timezone.utc).replace(tzinfo=None)
        return dt_utc.strftime("%Y-%m-%d %H:%M:%S")
    except Exception:
        return None


def connect_mysql(host, port, user, password, database):
    return mysql.connector.connect(
        host=host,
        port=port,
        user=user,
        password=password,
        database=database,
        autocommit=False,
    )


def iter_chat_files(data_root: str):
    # data_root: e.g. data_set/data
    for name in os.listdir(data_root):
        path = os.path.join(data_root, name)
        if os.path.isdir(path):
            continue
        m = CHAT_FILE_RE.match(name)
        if not m:
            continue
        stream_hash, seg = m.group(1).lower(), int(m.group(2))
        yield stream_hash, seg, path


def iter_meta_files(meta_dir: str):
    for name in os.listdir(meta_dir):
        path = os.path.join(meta_dir, name)
        if os.path.isdir(path):
            continue
        m = META_FILE_RE.match(name)
        if not m:
            continue
        stream_hash, seg = m.group(1).lower(), int(m.group(2))
        yield stream_hash, seg, path


def ingest_chat_file(
    conn, stream_hash: str, segment_no: int, filepath: str, batch_size: int = 5000
):
    """
    Insert chat messages into chat_message_static.
    Uses INSERT IGNORE to skip duplicates if rerun.
    """
    insert_sql = """
        INSERT IGNORE INTO chat_message_static
        (stream_hash, segment_no, offset_ms, msg_seq, user_hash, message)
        VALUES (%s, %s, %s, %s, %s, %s)
    """

    cur = conn.cursor()
    rows = []
    total = 0

    with open(filepath, "r", encoding="utf-8", errors="replace", newline="") as f:
        reader = csv.DictReader(f)
        # Expect columns: Time,User,Message
        msg_seq = 0
        for r in reader:
            msg_seq += 1
            try:
                t = float(r["Time"])
            except Exception:
                # skip bad rows
                continue
            offset_ms = int(round(t * 1000.0))
            user_hash = (r.get("User") or "").strip().lower()
            message = r.get("Message") or ""
            rows.append(
                (stream_hash, segment_no, offset_ms, msg_seq, user_hash, message)
            )

            if len(rows) >= batch_size:
                cur.executemany(insert_sql, rows)
                total += len(rows)
                rows.clear()

    if rows:
        cur.executemany(insert_sql, rows)
        total += len(rows)
        rows.clear()

    conn.commit()
    cur.close()
    return total


def ingest_meta_file(conn, stream_hash: str, segment_no: int, filepath: str):
    """
    Insert meta into segment_meta_static.
    File content in your example looks like a JSON object.
    We'll read entire file, parse JSON, and map common fields.
    """
    with open(filepath, "r", encoding="utf-8", errors="replace") as f:
        content = f.read().strip()

    # Some meta files might have extra whitespace/newlines; try to locate JSON
    meta_obj = None
    try:
        meta_obj = json.loads(content)
    except Exception:
        # Attempt: if it's CSV-like with one JSON cell, try last-resort extraction
        # (e.g., content might contain quotes or BOM)
        content2 = content.strip("\ufeff").strip()
        meta_obj = json.loads(content2)

    stream_start = iso_z_to_mysql_datetime(meta_obj.get("stream_start_date"))
    stream_language = meta_obj.get("stream_language")
    stream_game_id = meta_obj.get("stream_game_id")
    stream_type = meta_obj.get("stream_type")
    stream_viewer_count = meta_obj.get("stream_viewer_count")

    user_view_count = meta_obj.get("user_view_count")
    user_broadcaster_type = meta_obj.get("user_broadcaster_type")

    upsert_sql = """
        INSERT INTO segment_meta_static
        (stream_hash, segment_no,
         stream_start_date_utc, stream_language, stream_game_id, stream_type, stream_viewer_count,
         user_view_count, user_broadcaster_type,
         meta_json)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON DUPLICATE KEY UPDATE
          stream_start_date_utc = VALUES(stream_start_date_utc),
          stream_language = VALUES(stream_language),
          stream_game_id = VALUES(stream_game_id),
          stream_type = VALUES(stream_type),
          stream_viewer_count = VALUES(stream_viewer_count),
          user_view_count = VALUES(user_view_count),
          user_broadcaster_type = VALUES(user_broadcaster_type),
          meta_json = VALUES(meta_json)
    """

    cur = conn.cursor()
    cur.execute(
        upsert_sql,
        (
            stream_hash,
            segment_no,
            stream_start,
            stream_language,
            stream_game_id,
            stream_type,
            stream_viewer_count,
            user_view_count,
            user_broadcaster_type,
            json.dumps(meta_obj, ensure_ascii=False),
        ),
    )
    conn.commit()
    cur.close()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument(
        "--data-root",
        default="data_set/data",
        help="Root directory that contains chat CSV files and Meta_Data/",
    )
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=3306)
    ap.add_argument("--user", default="twitch_ingest")
    ap.add_argument("--password", default="123456!")
    ap.add_argument("--db", default="twitch_chat")
    ap.add_argument("--batch-size", type=int, default=5000)
    ap.add_argument("--only", choices=["all", "chat", "meta"], default="meta")
    args = ap.parse_args()

    data_root = args.data_root
    meta_dir = os.path.join(data_root, "Meta_Data")

    conn = connect_mysql(args.host, args.port, args.user, args.password, args.db)

    try:
        if args.only in ("all", "meta"):
            if os.path.isdir(meta_dir):
                for stream_hash, seg, path in iter_meta_files(meta_dir):
                    print(f"[META] {stream_hash}_{seg} <- {path}")
                    ingest_meta_file(conn, stream_hash, seg, path)
            else:
                print(f"[WARN] Meta_Data directory not found: {meta_dir}")

        if args.only in ("all", "chat"):
            for stream_hash, seg, path in iter_chat_files(data_root):
                print(f"[CHAT] {stream_hash}_{seg} <- {path}")
                inserted = ingest_chat_file(
                    conn, stream_hash, seg, path, batch_size=args.batch_size
                )
                print(f"       inserted/attempted rows: {inserted}")

    finally:
        conn.close()


if __name__ == "__main__":
    main()
