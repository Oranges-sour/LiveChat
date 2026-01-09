#!/usr/bin/env python3
import os
from datetime import datetime
from typing import Any, Dict, List, Tuple

import pymysql
from flask import Flask, jsonify, request, Response

app = Flask(__name__)

DB_HOST = os.getenv("MYSQL_HOST", "127.0.0.1")
DB_PORT = int(os.getenv("MYSQL_PORT", "3306"))
DB_USER = os.getenv("MYSQL_USER", "root")
DB_PASS = os.getenv("MYSQL_PASSWORD", "")
DB_NAME = os.getenv("MYSQL_DB", "twitch_dashboard")
DB_TABLE = os.getenv("MYSQL_TABLE", "room_msg_cnt_10m")

# 建立链接
def get_conn():
    return pymysql.connect(
        host=DB_HOST,
        port=DB_PORT,
        user=DB_USER,
        password=DB_PASS,
        database=DB_NAME,
        cursorclass=pymysql.cursors.DictCursor,
        autocommit=True,
    )

# 获得最新窗口的 top 房间
def fetch_latest_top(limit: int = 10) -> List[Dict[str, Any]]:
    sql = f"""
        SELECT room_id, msg_cnt_10m, window_start, window_end
        FROM `{DB_TABLE}`
        WHERE window_start = (SELECT MAX(window_start) FROM `{DB_TABLE}`)
        ORDER BY msg_cnt_10m DESC
        LIMIT %s
    """
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(sql, (limit,))
            return cur.fetchall()

# 获得一个房间的弹幕数历史
def fetch_room_series(room_id: str, limit: int = 50) -> List[Dict[str, Any]]:
    sql = f"""
        SELECT window_start, window_end, msg_cnt_10m
        FROM `{DB_TABLE}`
        WHERE room_id = %s
        ORDER BY window_start DESC
        LIMIT %s
    """
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(sql, (room_id, limit))
            rows = cur.fetchall()
    return list(reversed(rows))

# 获得所有房间
def fetch_rooms(limit: int = 50) -> List[str]:
    sql = f"""
        SELECT DISTINCT room_id
        FROM `{DB_TABLE}`
        ORDER BY room_id ASC
        LIMIT %s
    """
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(sql, (limit,))
            rows = cur.fetchall()
    return [r["room_id"] for r in rows]

# 获得历史累计top房间
def fetch_all_rooms_totals(limit: int = 100) -> List[Dict[str, Any]]:
    sql = f"""
        SELECT room_id, SUM(msg_cnt_10m) AS total_msg_cnt
        FROM `{DB_TABLE}`
        GROUP BY room_id
        ORDER BY total_msg_cnt DESC
        LIMIT %s
    """
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(sql, (limit,))
            return cur.fetchall()


@app.route("/")
def index() -> Response:
    html = """
<!doctype html>
<html lang="zh-CN">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>Twitch 实时看板</title>
  <style>
    :root {
      --bg: #f6f4ee;
      --panel: #ffffff;
      --text: #1c232d;
      --muted: #5a6676;
      --accent: #ff8a3d;
      --accent-2: #2a9d8f;
      --border: rgba(26, 32, 44, 0.12);
      --soft: rgba(26, 32, 44, 0.06);
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      font-family: "Source Sans 3", "Noto Sans SC", system-ui, -apple-system, Segoe UI, sans-serif;
      background: radial-gradient(900px 420px at 10% -10%, #fff1de 0%, transparent 60%),
                  radial-gradient(780px 360px at 95% 0%, #dff4ff 0%, transparent 55%),
                  radial-gradient(680px 320px at 50% 120%, #f6f0ff 0%, transparent 60%),
                  var(--bg);
      color: var(--text);
    }
    header {
      padding: 24px 28px 10px;
    }
    h1 {
      margin: 0 0 8px;
      font-size: 24px;
      letter-spacing: 0.5px;
    }
    .sub {
      color: var(--muted);
      font-size: 13px;
    }
    .grid {
      display: grid;
      grid-template-columns: 1fr;
      gap: 12px;
      padding: 12px 20px 16px;
    }
    @media (min-width: 980px) {
      .grid { grid-template-columns: 1fr 1.25fr; align-items: stretch; }
    }
    .stack {
      display: grid;
      gap: 12px;
    }
    .card {
      background: linear-gradient(180deg, rgba(255,255,255,0.9), rgba(255,255,255,0.82));
      border: 1px solid var(--border);
      border-radius: 16px;
      padding: 12px 14px 10px;
      box-shadow: 0 18px 40px rgba(17, 24, 39, 0.08);
      min-height: 200px;
    }
    .card h2 {
      margin: 0 0 8px;
      font-size: 14px;
      color: var(--muted);
      letter-spacing: 0.4px;
    }
    .toolbar {
      display: flex;
      gap: 10px;
      align-items: center;
      margin-bottom: 6px;
    }
    select {
      background: #f8f9fb;
      color: var(--text);
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 6px 10px;
    }
    .pill {
      font-size: 12px;
      color: #2a2d32;
      background: linear-gradient(120deg, #ffe6da, #ffe8b6);
      padding: 4px 8px;
      border-radius: 999px;
    }
    .meta {
      display: flex;
      gap: 10px;
      align-items: center;
      color: var(--muted);
      font-size: 12px;
      margin-top: 4px;
    }
  </style>
</head>
<body>
  <header>
    <h1>实时弹幕看板</h1>
    <div class="sub">MySQL -> dashboard（每 10 分钟窗口聚合）</div>
  </header>
  <section class="grid">
    <div class="stack">
      <div class="card">
        <h2>最新窗口 Top 房间</h2>
        <canvas id="topChart" height="140"></canvas>
        <div class="meta">
          <span class="pill" id="windowTime">--</span>
          <span>自动刷新：5 秒</span>
        </div>
      </div>
      <div class="card">
        <h2>总弹幕 Top 房间</h2>
        <canvas id="totalChart" height="140"></canvas>
        <div class="meta">
          <span>按历史累计排序</span>
        </div>
      </div>
    </div>
    <div class="card">
      <h2>房间趋势</h2>
      <div class="toolbar">
        <label for="roomSelect" class="sub">选择房间</label>
        <select id="roomSelect"></select>
      </div>
      <canvas id="seriesChart" height="220"></canvas>
    </div>
  </section>

  <script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.1/dist/chart.umd.min.js"></script>
  <script>
    const topCtx = document.getElementById('topChart').getContext('2d');
    const seriesCtx = document.getElementById('seriesChart').getContext('2d');
    const totalCtx = document.getElementById('totalChart').getContext('2d');
    const windowTimeEl = document.getElementById('windowTime');
    const roomSelect = document.getElementById('roomSelect');

    const topChart = new Chart(topCtx, {
      type: 'bar',
      data: { labels: [], datasets: [{ label: '10 分钟弹幕数', data: [], backgroundColor: '#ff8a3d' }] },
      options: {
        responsive: true,
        plugins: { legend: { display: false } },
        scales: {
          x: { ticks: { color: '#5a6676' } },
          y: { ticks: { color: '#5a6676' }, grid: { color: 'rgba(26, 32, 44, 0.12)' } }
        }
      }
    });

    const seriesChart = new Chart(seriesCtx, {
      type: 'line',
      data: { labels: [], datasets: [{ label: '10 分钟弹幕数', data: [], borderColor: '#2a9d8f', backgroundColor: 'rgba(42,157,143,0.12)', fill: true, tension: 0.3 }] },
      options: {
        responsive: true,
        plugins: { legend: { display: false } },
        scales: {
          x: { ticks: { color: '#5a6676' } },
          y: { ticks: { color: '#5a6676' }, grid: { color: 'rgba(26, 32, 44, 0.12)' } }
        }
      }
    });

    const totalChart = new Chart(totalCtx, {
      type: 'bar',
      data: { labels: [], datasets: [{ label: '累计弹幕数', data: [], backgroundColor: '#7aa2ff' }] },
      options: {
        responsive: true,
        plugins: { legend: { display: false } },
        scales: {
          x: { ticks: { color: '#5a6676' } },
          y: { ticks: { color: '#5a6676' }, grid: { color: 'rgba(26, 32, 44, 0.12)' } }
        }
      }
    });

    async function fetchJSON(url) {
      const res = await fetch(url);
      if (!res.ok) throw new Error('Network error');
      return res.json();
    }

    function shortRoomId(roomId) {
      return roomId ? roomId.slice(0, 7) : '';
    }

    async function refreshTop() {
      const data = await fetchJSON('/api/latest_top');
      const labels = data.items.map(x => x.room_id);
      const values = data.items.map(x => x.msg_cnt_10m);
      topChart.data.labels = labels.map(shortRoomId);
      topChart.data.datasets[0].data = values;
      topChart.update();
      windowTimeEl.textContent = data.window_range || '--';

      if (roomSelect.options.length === 0 && labels.length > 0) {
        roomSelect.innerHTML = labels.map(r => `<option value="${r}">${shortRoomId(r)}</option>`).join('');
        roomSelect.value = labels[0];
        await refreshSeries();
      }
    }

    async function refreshRooms() {
      const data = await fetchJSON('/api/rooms');
      const current = roomSelect.value;
      roomSelect.innerHTML = data.rooms.map(r => `<option value="${r}">${shortRoomId(r)}</option>`).join('');
      if (current && data.rooms.includes(current)) {
        roomSelect.value = current;
      }
    }

    async function refreshSeries() {
      const roomId = roomSelect.value;
      if (!roomId) return;
      const data = await fetchJSON(`/api/room_series?room_id=${encodeURIComponent(roomId)}`);
      seriesChart.data.labels = data.items.map(x => x.window_start);
      seriesChart.data.datasets[0].data = data.items.map(x => x.msg_cnt_10m);
      seriesChart.update();
    }

    async function refreshTotals() {
      const data = await fetchJSON('/api/all_rooms_totals');
      totalChart.data.labels = data.items.map(x => shortRoomId(x.room_id));
      totalChart.data.datasets[0].data = data.items.map(x => x.total_msg_cnt);
      totalChart.update();
    }

    roomSelect.addEventListener('change', refreshSeries);

    async function tick() {
      try {
        await refreshTop();
        await refreshRooms();
        await refreshTotals();
      } catch (err) {
        console.error(err);
      }
    }

    tick();
    setInterval(tick, 5000);
  </script>
</body>
</html>
    """
    return Response(html, mimetype="text/html")


@app.route("/api/latest_top")
def api_latest_top():
    try:
        items = fetch_latest_top(limit=int(request.args.get("limit", 10)))
        if items:
            ws = items[0]["window_start"]
            we = items[0]["window_end"]
            window_range = f"{ws} ~ {we}"
        else:
            window_range = None
        return jsonify({"items": items, "window_range": window_range})
    except Exception as exc:
        return jsonify({"error": str(exc), "items": []}), 500


@app.route("/api/room_series")
def api_room_series():
    room_id = request.args.get("room_id")
    if not room_id:
        return jsonify({"error": "room_id is required", "items": []}), 400
    try:
        items = fetch_room_series(room_id, limit=int(request.args.get("limit", 50)))
        for item in items:
            if isinstance(item.get("window_start"), datetime):
                item["window_start"] = item["window_start"].strftime("%H:%M")
        return jsonify({"items": items})
    except Exception as exc:
        return jsonify({"error": str(exc), "items": []}), 500


@app.route("/api/rooms")
def api_rooms():
    try:
        rooms = fetch_rooms(limit=int(request.args.get("limit", 50)))
        return jsonify({"rooms": rooms})
    except Exception as exc:
        return jsonify({"error": str(exc), "rooms": []}), 500


@app.route("/api/all_rooms_totals")
def api_all_rooms_totals():
    try:
        items = fetch_all_rooms_totals(limit=int(request.args.get("limit", 50)))
        return jsonify({"items": items})
    except Exception as exc:
        return jsonify({"error": str(exc), "items": []}), 500


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.getenv("DASH_PORT", "9973")), debug=True)
