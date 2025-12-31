import os
import csv
import re
import argparse
from decimal import Decimal, InvalidOperation

import mysql.connector


_WS_RE = re.compile(r"\s+")


def normalize_text(s: str) -> str:
    """
    按要求“删除回车”：把所有换行/回车替换为空格，并压缩多余空白。
    """
    if s is None:
        return ""
    s = s.replace("\r\n", " ").replace("\r", " ").replace("\n", " ")
    s = _WS_RE.sub(" ", s).strip()
    return s


def connect_mysql(host: str, port: int, user: str, password: str, database: str):
    return mysql.connector.connect(
        host=host,
        port=port,
        user=user,
        password=password,
        database=database,
        autocommit=False,
    )


def ingest_toxic_csv(conn, csv_path: str, batch_size: int = 2000):
    insert_sql = """
        INSERT INTO toxic_text_static (text, y, source_file, source_row)
        VALUES (%s, %s, %s, %s)
    """

    base_name = os.path.basename(csv_path)
    cur = conn.cursor()

    rows = []
    inserted = 0

    # 关键：newline="" 让 csv 模块正确处理“字段内换行”
    with open(csv_path, "r", encoding="utf-8", errors="replace", newline="") as f:
        reader = csv.DictReader(
            f,
            delimiter=",",
            quotechar='"',
            doublequote=True,  # 处理 "" -> "
            skipinitialspace=False,
        )

        # 期望列名：text,y
        source_row = 0
        for r in reader:
            source_row += 1
            raw_text = r.get("text", "")
            raw_y = r.get("y", "")

            text = normalize_text(raw_text)

            # y 是 0~1 小数：用 Decimal 更稳
            try:
                y = Decimal(str(raw_y).strip())
            except (InvalidOperation, TypeError):
                # 跳过坏行
                continue

            rows.append((text, y, base_name, source_row))

            if len(rows) >= batch_size:
                cur.executemany(insert_sql, rows)
                inserted += len(rows)
                print(f"Inserted {inserted} rows so far...")
                rows.clear()

    if rows:
        cur.executemany(insert_sql, rows)
        inserted += len(rows)
        print(f"Inserted {inserted} rows so far...")
        rows.clear()

    conn.commit()
    cur.close()
    return inserted


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--csv", required=True, help="毒性文本 CSV 文件路径（列：text,y）")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=3306)
    ap.add_argument("--user", default="twitch_ingest")
    ap.add_argument("--password", required=True)
    ap.add_argument("--db", default="twitch_chat")
    ap.add_argument("--batch-size", type=int, default=2000)
    args = ap.parse_args()

    conn = connect_mysql(args.host, args.port, args.user, args.password, args.db)
    try:
        n = ingest_toxic_csv(conn, args.csv, batch_size=args.batch_size)
        print(f"Done. Inserted rows: {n}")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
