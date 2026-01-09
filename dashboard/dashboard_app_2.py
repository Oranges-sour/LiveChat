#!/usr/bin/env python3
import os
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional, Tuple

import pymysql
from flask import Flask, jsonify, request, Response

app = Flask(__name__)

DB_HOST = os.getenv("MYSQL_HOST", "127.0.0.1")
DB_PORT = int(os.getenv("MYSQL_PORT", "3306"))
DB_USER = os.getenv("MYSQL_USER", "root")
DB_PASS = os.getenv("MYSQL_PASSWORD", "")
DB_NAME = os.getenv("MYSQL_DB", "twitch_dashboard")
DB_TABLE_AGG = os.getenv("MYSQL_TABLE_AGG", "room_toxic_10m")
DB_TABLE_TOPN = os.getenv("MYSQL_TABLE_TOPN", "room_toxic_topn_10m")
DB_TABLE_META = os.getenv("MYSQL_TABLE_META", "dashboard_meta")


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

# 读取模拟时间元信息
def fetch_sim_meta() -> Optional[Tuple[datetime, float]]:
    sql = f"""
        SELECT real_start_time, speedup
        FROM `{DB_TABLE_META}`
        WHERE id = 1
        LIMIT 1
    """
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(sql)
            row = cur.fetchone()
    if not row:
        return None
    real_start = row.get("real_start_time")
    speedup = row.get("speedup")
    if not isinstance(real_start, datetime) or speedup is None:
        return None
    return real_start, float(speedup)

# 获得当前模拟时间
def get_simulated_now() -> datetime:
    meta = fetch_sim_meta()
    if not meta:
        return datetime.now()
    real_start, speedup = meta
    real_elapsed = datetime.now() - real_start
    return real_start + real_elapsed * speedup

# 某个时间范围内，每个房间的毒性占比”，并按毒性占比排序取 TopN
def fetch_latest_rooms(limit: int = 10, simulated_now: Optional[datetime] = None) -> List[Dict[str, Any]]:
    if simulated_now is None:
        simulated_now = get_simulated_now()
    start_time = simulated_now - timedelta(hours=9200)
    sql = f"""
        SELECT room_id,
               SUM(msg_cnt_10m) AS msg_cnt_4h,
               SUM(toxic_cnt_10m) AS toxic_cnt_4h,
               SUM(toxic_cnt_10m) / NULLIF(SUM(msg_cnt_10m), 0) AS toxic_ratio_4h
        FROM `{DB_TABLE_AGG}`
        WHERE window_start >= %s
        GROUP BY room_id
        ORDER BY toxic_ratio_4h DESC
        LIMIT %s
    """
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(sql, (start_time, limit))
            return cur.fetchall()

# 获得一个房间的历史数据
def fetch_room_series(room_id: str, limit: int = 50) -> List[Dict[str, Any]]:
    sql = f"""
        SELECT window_start, window_end, msg_cnt_10m, toxic_cnt_10m,
               toxic_ratio_10m, toxicity_avg_10m
        FROM `{DB_TABLE_AGG}`
        WHERE room_id = %s
        ORDER BY window_start DESC
        LIMIT %s
    """
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(sql, (room_id, limit))
            rows = cur.fetchall()
    return list(reversed(rows))

# 获得所有房间号
def fetch_rooms(limit: int = 50) -> List[str]:
    sql = f"""
        SELECT DISTINCT room_id
        FROM `{DB_TABLE_AGG}`
        ORDER BY room_id ASC
        LIMIT %s
    """
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(sql, (limit,))
            rows = cur.fetchall()
    return [r["room_id"] for r in rows]

# 获得历史房间 topn 消息
def fetch_latest_topn(
    room_id: str, limit: Optional[int] = None, offset: Optional[int] = None
) -> List[Dict[str, Any]]:
    sql = f"""
        SELECT window_start, window_end, event_time, user_id, msg_id,
               toxicity_score, text
        FROM `{DB_TABLE_TOPN}`
        WHERE room_id = %s
        ORDER BY event_time ASC
    """
    params = [room_id]
    if limit is not None:
        sql += "\n        LIMIT %s"
        params.append(limit)
        if offset is not None:
            sql += " OFFSET %s"
            params.append(offset)
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchall()


@app.route("/")
def index() -> Response:
    html = """
<!doctype html>
<html lang="zh-CN">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>Twitch 毒性文本看板</title>
  <style>
    :root {
      --bg: #f6f4ee;
      --panel: #ffffff;
      --text: #1c232d;
      --muted: #5a6676;
      --accent: #ff7a59;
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
      .grid { grid-template-columns: 1fr 1.3fr; align-items: stretch; }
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
      min-height: 180px;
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
    button {
      background: #ffffff;
      color: var(--text);
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 6px 10px;
      cursor: pointer;
      transition: transform 120ms ease, box-shadow 120ms ease;
    }
    button:hover {
      transform: translateY(-1px);
      box-shadow: 0 10px 20px rgba(17, 24, 39, 0.08);
    }
    button:disabled {
      cursor: not-allowed;
      opacity: 0.55;
      box-shadow: none;
      transform: none;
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
    .table-wrap {
      max-height: 420px;
      overflow: auto;
      border: 1px solid var(--soft);
      border-radius: 10px;
      background: #ffffff;
    }
    table {
      width: 100%;
      border-collapse: collapse;
      font-size: 12px;
    }
    thead {
      color: var(--muted);
      text-align: left;
    }
    th, td {
      padding: 6px 8px;
      border-bottom: 1px solid var(--soft);
      vertical-align: top;
    }
    tbody tr:hover {
      background: rgba(42, 157, 143, 0.08);
    }
    .text-cell {
      max-width: 360px;
      word-break: break-word;
    }
  </style>
</head>
<body>
  <header>
    <h1>毒性文本监控</h1>
    <div class="sub">MySQL -> dashboard（每 10 分钟窗口聚合 + TopN）</div>
  </header>
  <section class="grid">
    <div class="stack">
      <div class="card">
        <h2>4 小时内毒性占比 Top 房间</h2>
        <canvas id="ratioChart" height="110"></canvas>
        <div class="meta">
          <span class="pill" id="windowTime">--</span>
          <span>自动刷新：5 秒</span>
        </div>
      </div>
      <div class="card">
        <h2>房间毒性趋势</h2>
        <div class="toolbar">
          <label for="roomSelect" class="sub">选择房间</label>
          <select id="roomSelect"></select>
        </div>
        <canvas id="seriesChart" height="150"></canvas>
      </div>
    </div>
    <div class="card">
      <h2>直播间毒性文本（按时间）</h2>
      <div class="toolbar">
        <label for="roomSelect2" class="sub">选择房间</label>
        <select id="roomSelect2"></select>
        <button id="prevPage" type="button">上一页</button>
        <button id="nextPage" type="button">下一页</button>
        <span class="sub" id="pageInfo">第 1 页</span>
      </div>
      <div class="table-wrap">
        <table>
          <thead>
            <tr>
              <th>时间</th>
              <th>用户</th>
              <th>分数</th>
              <th>文本</th>
            </tr>
          </thead>
          <tbody id="topnBody"></tbody>
        </table>
      </div>
    </div>
  </section>

  <script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.1/dist/chart.umd.min.js"></script>
  <script>
    const ratioCtx = document.getElementById('ratioChart').getContext('2d');
    const seriesCtx = document.getElementById('seriesChart').getContext('2d');
    const windowTimeEl = document.getElementById('windowTime');
    const roomSelect = document.getElementById('roomSelect');
    const roomSelect2 = document.getElementById('roomSelect2');
    const topnBody = document.getElementById('topnBody');
    const prevPageBtn = document.getElementById('prevPage');
    const nextPageBtn = document.getElementById('nextPage');
    const pageInfoEl = document.getElementById('pageInfo');
    let currentPage = 1;
    const pageSize = 50;

    const ratioChart = new Chart(ratioCtx, {
      type: 'bar',
      data: { labels: [], datasets: [{ label: '毒性占比', data: [], backgroundColor: '#ff7a59' }] },
      options: {
        responsive: true,
        plugins: { legend: { display: false } },
        scales: {
          x: { ticks: { color: '#5a6676' } },
          y: { ticks: { color: '#5a6676' }, grid: { color: 'rgba(26, 32, 44, 0.12)' }, min: 0, max: 1 }
        }
      }
    });

    const seriesChart = new Chart(seriesCtx, {
      type: 'line',
      data: {
        labels: [],
        datasets: [
          { label: '平均毒性', data: [], borderColor: '#2a9d8f', backgroundColor: 'rgba(42,157,143,0.12)', fill: true, tension: 0.3 }
        ]
      },
      options: {
        responsive: true,
        plugins: { legend: { labels: { color: '#5a6676' } } },
        scales: {
          x: { ticks: { color: '#5a6676' } },
          y: { ticks: { color: '#5a6676' }, grid: { color: 'rgba(26, 32, 44, 0.12)' }, min: 0, max: 1 }
        }
      }
    });

    function updateYAxisMax(chart, values) {
      const maxValue = Math.max(0, ...values);
      const padded = maxValue <= 0 ? 0.01 : Math.min(1, Math.max(0.01, maxValue * 1.2));
      chart.options.scales.y.max = padded;
    }

    async function fetchJSON(url) {
      const res = await fetch(url);
      if (!res.ok) throw new Error('Network error');
      return res.json();
    }

    function shortRoomId(roomId) {
      return roomId ? roomId.slice(0, 7) : '';
    }

    async function refreshTop() {
      const data = await fetchJSON('/api/latest_rooms');
      const labels = data.items.map(x => x.room_id);
      const values = data.items.map(x => x.toxic_ratio_4h);
      ratioChart.data.labels = labels.map(shortRoomId);
      ratioChart.data.datasets[0].data = values;
      updateYAxisMax(ratioChart, values);
      ratioChart.update();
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

      const current2 = roomSelect2.value;
      roomSelect2.innerHTML = data.rooms.map(r => `<option value="${r}">${shortRoomId(r)}</option>`).join('');
      if (current2 && data.rooms.includes(current2)) {
        roomSelect2.value = current2;
      } else if (data.rooms.length > 0) {
        roomSelect2.value = data.rooms[0];
      }
    }

    async function refreshSeries() {
      const roomId = roomSelect.value;
      if (!roomId) return;
      const data = await fetchJSON(`/api/room_series?room_id=${encodeURIComponent(roomId)}`);
      const labels = data.items.map(x => x.window_start);
      const avgValues = data.items.map(x => x.toxicity_avg_10m);
      seriesChart.data.labels = labels;
      seriesChart.data.datasets[0].data = avgValues;
      updateYAxisMax(seriesChart, avgValues);
      seriesChart.update();
    }

    async function refreshTopn() {
      const roomId = roomSelect2.value;
      if (!roomId) return;
      const offset = (currentPage - 1) * pageSize;
      const data = await fetchJSON(`/api/latest_topn?room_id=${encodeURIComponent(roomId)}&limit=${pageSize}&offset=${offset}`);
      topnBody.innerHTML = data.items.map(x => `
        <tr>
          <td>${x.event_time || '--'}</td>
          <td>${x.user_id ? x.user_id.slice(0, 7) : '--'}</td>
          <td>${Number(x.toxicity_score).toFixed(3)}</td>
          <td class="text-cell">${x.text || ''}</td>
        </tr>
      `).join('');
      pageInfoEl.textContent = `第 ${currentPage} 页`;
      prevPageBtn.disabled = currentPage <= 1;
      nextPageBtn.disabled = data.items.length < pageSize;
    }

    roomSelect.addEventListener('change', refreshSeries);
    roomSelect2.addEventListener('change', () => {
      currentPage = 1;
      refreshTopn();
    });
    prevPageBtn.addEventListener('click', () => {
      if (currentPage > 1) {
        currentPage -= 1;
        refreshTopn();
      }
    });
    nextPageBtn.addEventListener('click', () => {
      currentPage += 1;
      refreshTopn();
    });

    async function tick() {
      try {
        await refreshTop();
        await refreshRooms();
        await refreshSeries();
        await refreshTopn();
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


@app.route("/api/latest_rooms")
def api_latest_rooms():
    try:
        simulated_now = get_simulated_now()
        items = fetch_latest_rooms(
            limit=int(request.args.get("limit", 10)), simulated_now=simulated_now
        )
        start = simulated_now - timedelta(hours=4)
        window_range = f"{start:%m-%d %H:%M} ~ {simulated_now:%m-%d %H:%M}" if items else None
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


@app.route("/api/latest_topn")
def api_latest_topn():
    room_id = request.args.get("room_id")
    if not room_id:
        return jsonify({"error": "room_id is required", "items": []}), 400
    try:
        limit_arg = request.args.get("limit")
        offset_arg = request.args.get("offset")
        limit = int(limit_arg) if limit_arg else None
        offset = int(offset_arg) if offset_arg else None
        items = fetch_latest_topn(room_id, limit=limit, offset=offset)
        for item in items:
            if isinstance(item.get("event_time"), datetime):
                item["event_time"] = item["event_time"].strftime("%H:%M:%S")
        return jsonify({"items": items})
    except Exception as exc:
        return jsonify({"error": str(exc), "items": []}), 500


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.getenv("DASH_PORT", "9974")), debug=True)
