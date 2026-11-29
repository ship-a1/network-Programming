"use strict";
(() => {
  const client = ClinicConnect(new ClinicClient({ role: "net" }));
  let metrics = null;
  function renderLog(rows) {
    const body = document.getElementById("message-log"); body.replaceChildren();
    ClinicUI.setText("log-badge", rows.length ? "通信记录" : "暂无消息");
    if (!rows.length) {
      const tr = document.createElement("tr"), td = document.createElement("td");
      td.colSpan = 6; td.className = "log-empty";
      td.textContent = "尚未收到通信记录。"; tr.append(td); body.append(tr); return;
    }
    rows.slice(-200).forEach(row => {
      const tr = document.createElement("tr");
      const values = [ClinicUI.time(row.ts), row.direction === "out" ? "发送 ↑" : row.direction === "in" ? "接收 ↓" : row.direction,
        row.type, row.req_id, row.code, row.seq];
      values.forEach(value => {
        const td = document.createElement("td"); td.textContent = value == null ? "—" : String(value);
        if (row.code != null && row.code !== 0) td.className = "error-text";
        tr.append(td);
      });
      body.append(tr);
    });
  }
  function render() {
    const text = ClinicUI.setText;
    text("metric-connections", metrics ? (metrics.active_ws ?? "—") + " / " + (metrics.active_tcp ?? "—") : "— / —");
    const number = value => typeof value === "number" && Number.isFinite(value) ? value.toFixed(1) : "—";
    for (const [id, key] of [["metric-rtt", "rtt_ms"], ["metric-lag", "screen_lag_ms"], ["metric-reconnect", "reconnect_ms"]]) {
      const item = metrics?.[key];
      text(id, number(typeof item === "number" ? item : item?.count === 0 ? null : item?.avg));
    }
    for (const [id, value] of [["tcp-rate", metrics?.tcp_ack_rate], ["udp-rate", metrics?.udp?.recv_rate]]) {
      text(id, typeof value === "number" && Number.isFinite(value) ? (value * 100).toFixed(1) + "%" : "—");
    }
    const disconnected = ["disconnected", "reconnecting", "unavailable"].includes(client.status);
    const connected = !!client.socket && client.socket.readyState === 1;
    text("network-status", client.demo ? "本地只读预览" : disconnected ? "连接中断" : metrics ? "指标已更新" : connected ? "已连接 · 尚无样本" : "正在连接");
    document.getElementById("network-status").dataset.state = disconnected ? "disconnected" : connected ? "connected" : "unavailable";
    text("ws-status", connected ? "已连接" : "未连接");
    text("tcp-status", disconnected ? "无法确认" : metrics?.active_tcp == null ? "等待网关数据" : metrics.active_tcp + " 条连接");
    text("rate-status", disconnected && metrics ? "历史数据" : metrics ? "网关实测" : "暂无数据");
    text("network-notice", disconnected ? "连接中断，现有指标为历史数据，不能代表当前状态。" :
      metrics ? "指标由网关采集；未提供的指标显示为 —。" : "等待指标样本，暂无数据。");
    text("metrics-updated", metrics ? ClinicUI.time(metrics.generated_at) + (disconnected ? "（已过期）" : "") : "尚无指标样本");
    renderLog(Array.isArray(metrics?.msg_log) ? metrics.msg_log : []);
  }
  client.on("metrics", data => { metrics = data; render(); });
  client.on("status", render);
  render(); client.start();
})();